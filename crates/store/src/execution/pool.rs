//! A starting state's verified rows, written to disk as each response arrives.
//!
//! Rows keep the form each value was received in, inline or hashed, since an authenticated
//! state can mix both (SUBSTRATE.md section 14). A child trie's rows are kept once under its root,
//! which every main row naming that root shares, as SDK `StateSync` maps child roots to their
//! parent keys (`client/network/sync/src/strategy/state_sync.rs:203`).
use core::cmp::Ordering;
use core::fmt;
use core::ops::Bound;
use std::fs;

use redb::{ReadableDatabase as _, TableDefinition};
use shukuzo_core::block::Header;
use shukuzo_core::merkle::StorageBytes;
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_state_machine::{
    Backend, BackendTransaction, DefaultError, IterArgs, StateMachineStats, StorageIterator,
    UsageInfo,
};
use sp_storage::{ChildInfo, StateVersion};
use trie_db::node::Value;

use crate::nodes::stored::{self, StoredRow};
use crate::store::FileBackend;
use crate::{Store, StoreError};

/// Byte length of a trie root.
const ROOT_BYTES: usize = 32;

// A row's value is whether it was received hashed, then its bytes; a child row's key is its
// trie's root, then its key in that trie.
const MAIN: TableDefinition<'static, &'static [u8], crate::state::MerkleBytes> =
    TableDefinition::new("main");
const CHILDREN: TableDefinition<'static, ChildKey<'static>, crate::state::MerkleBytes> =
    TableDefinition::new("children");

/// A child row's key: its trie's root, then its key in that trie. Stored in the layout of the
/// tuple of its fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ChildKey<'key> {
    root: [u8; ROOT_BYTES],
    key: &'key [u8],
}

impl redb::Value for ChildKey<'_> {
    type SelfType<'key>
        = ChildKey<'key>
    where
        Self: 'key;
    type AsBytes<'child>
        = Vec<u8>
    where
        Self: 'child;

    fn fixed_width() -> Option<usize> {
        <([u8; ROOT_BYTES], &'static [u8]) as redb::Value>::fixed_width()
    }

    fn from_bytes<'key>(data: &'key [u8]) -> ChildKey<'key>
    where
        Self: 'key,
    {
        let (root, key) = <([u8; ROOT_BYTES], &'static [u8]) as redb::Value>::from_bytes(data);
        ChildKey { root, key }
    }

    fn as_bytes<'value, 'key: 'value>(value: &'value ChildKey<'key>) -> Vec<u8>
    where
        Self: 'key,
    {
        <([u8; ROOT_BYTES], &'static [u8]) as redb::Value>::as_bytes(&(value.root, value.key))
    }

    fn type_name() -> redb::TypeName {
        <([u8; ROOT_BYTES], &'static [u8]) as redb::Value>::type_name()
    }
}

impl redb::Key for ChildKey<'_> {
    fn compare(data1: &[u8], data2: &[u8]) -> Ordering {
        <([u8; ROOT_BYTES], &'static [u8]) as redb::Key>::compare(data1, data2)
    }
}

type MainTable = redb::ReadOnlyTable<&'static [u8], crate::state::MerkleBytes>;
type ChildTable = redb::ReadOnlyTable<ChildKey<'static>, crate::state::MerkleBytes>;
type Stream = Box<dyn Iterator<Item = Result<StoredRow, StoreError>>>;

/// One verified response's rows: main rows, then each child trie's rows under its root.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Response {
    /// The main trie's rows in key order.
    main: Vec<StoredRow>,
    /// Each child trie's root with its rows in key order.
    children: Vec<(H256, Vec<StoredRow>)>,
}

impl Response {
    /// The rows of a range proof's verified `states`, read from `start` as
    /// `read_range_proof_check_with_child_on_proving_backend` read them, each value in the form
    /// its proof node gives it. The main level resumes after `start`'s main key; a child level
    /// resumes after `start`'s child key when it is the first child level of a two-key `start`,
    /// and otherwise starts at the empty key.
    pub fn proved(
        nodes: &sp_trie::MemoryDB<BlakeTwo256>,
        root: &H256,
        states: &sp_state_machine::KeyValueStates,
        start: &[Vec<u8>],
    ) -> Result<Self, StoreError> {
        let mut response = Self::default();
        for (level, state) in states.0.iter().enumerate() {
            if state.key_values.is_empty() {
                continue;
            }
            let (root, after) = match level {
                0 => (*root, start.first()),
                _ => (
                    crate::execution::trie::child_root(&state.state_root)?,
                    if level == 1 { start.get(1) } else { None },
                ),
            };
            let rows = level_rows(nodes, &root, after, &state.key_values)?;
            match level {
                0 => response.main = rows,
                _ => response.children.push((root, rows)),
            }
        }
        Ok(response)
    }

    /// Every row of the state at `root` whose nodes `storage` holds, as one response.
    #[cfg(any(test, feature = "testing"))]
    pub fn whole<S: sp_state_machine::TrieBackendStorage<BlakeTwo256>>(
        storage: &S,
        root: &H256,
    ) -> Result<Self, StoreError> {
        let main: Result<Vec<StoredRow>, StoreError> =
            testing::rows_in(storage, None, &[], root)?.collect();
        let main = main?;
        let mut children = Vec::new();
        for row in &main {
            if let Some(storage_key) =
                row.key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            {
                let child_trie_root = crate::execution::trie::child_root(&row.value.bytes)?;
                let child = ChildInfo::new_default(storage_key);
                let rows: Result<Vec<StoredRow>, StoreError> =
                    testing::rows_in(storage, Some(child), &[], &child_trie_root)?.collect();
                let rows = rows?;
                children.push((child_trie_root, rows));
            }
        }
        Ok(Self { main, children })
    }

    /// Keeps the main keys the receiving intervals have not written yet.
    pub fn retain_main<F: Fn(&[u8]) -> bool>(&mut self, keep: F) {
        self.main.retain(|row| keep(&row.key));
    }
}

/// One trie's rows in `values`, the keys after `after`, with each value's form from the
/// proof node holding it. The walk stops at the last key, never reaching past the range.
fn level_rows(
    nodes: &sp_trie::MemoryDB<BlakeTwo256>,
    root: &H256,
    after: Option<&Vec<u8>>,
    values: &[(Vec<u8>, Vec<u8>)],
) -> Result<Vec<StoredRow>, StoreError> {
    let trie = sp_trie::TrieDBBuilder::<sp_trie::LayoutV1<BlakeTwo256>>::new(nodes, root).build();
    let mut iter =
        trie_db::TrieDBNodeIterator::new(&trie).map_err(shukuzo_core::merkle::MerkleError::from)?;
    if let Some(after) = after {
        trie_db::TrieIterator::seek(&mut iter, after)
            .map_err(shukuzo_core::merkle::MerkleError::from)?;
    }
    let mut rows = Vec::with_capacity(values.len());
    let mut expected = values.iter();
    let mut next = expected.next();
    // Bound: each pass pulls one node from `iter` until `expected` ends or `iter` exhausts.
    while let Some((key, expected_value)) = next {
        let Some(item) = iter.next() else { return Err(StoreError::InvalidProof) };
        let (mut path, _, node) = item.map_err(shukuzo_core::merkle::MerkleError::from)?;
        let Some(found) = crate::execution::trie::node_value(node.node(), &mut path) else {
            continue;
        };
        let (found_key, nibble) = path.as_prefix();
        if nibble.is_some() {
            return Err(StoreError::InvalidProof);
        }
        if after.is_some_and(|after| found_key <= after.as_slice()) {
            continue;
        }
        if found_key != key.as_slice() {
            return Err(StoreError::InvalidProof);
        }
        let value =
            StorageBytes { hashed: matches!(found, Value::Node(_)), bytes: expected_value.clone() };
        rows.push(StoredRow { key: key.clone(), value });
        next = expected.next();
    }
    Ok(rows)
}

/// One reception's rows in a database under the store's `pending` directory, which the next
/// open empties after a kill.
pub struct Pool {
    // Fields drop in order: the database, then the directory.
    db: redb::Database,
    writes: crate::metrics::Writes,
    header: Header,
    directory: tempfile::TempDir,
}

impl fmt::Debug for Pool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pool")
            .field("number", &self.header.number)
            .field("root", &self.header.state_root)
            .finish_non_exhaustive()
    }
}

impl Pool {
    /// An empty pool for `header`'s state in a new `pending` directory, with a `cache`-byte
    /// database cache.
    pub fn try_new(store: &Store, header: Header, cache: usize) -> Result<Self, StoreError> {
        let directory = store.pending()?;
        let path = directory.path().join("state.redb");
        let file = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(crate::error::access(&path))?;
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(cache);
        let writes = store.core().writes.database("reception");
        let db = builder.create_with_backend(FileBackend { file, path, writes: writes.clone() })?;
        let write = db.begin_write()?;
        let _ = write.open_table(MAIN)?;
        let _ = write.open_table(CHILDREN)?;
        crate::sync::commit(write, &writes)?;
        Ok(Self { db, writes, header, directory })
    }

    /// The authenticated header whose state root every response is verified against.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// Writes one verified response's rows in key order in one flushed commit.
    pub fn insert(&self, response: &Response) -> Result<(), StoreError> {
        let write = self.db.begin_write()?;
        {
            let mut main = write.open_table(MAIN)?;
            for row in &response.main {
                let _ = main.insert(row.key.as_slice(), row.value.as_slice())?;
            }
            let mut children = write.open_table(CHILDREN)?;
            for (root, rows) in &response.children {
                for row in rows {
                    let key = ChildKey { root: root.0, key: row.key.as_slice() };
                    let _ = children.insert(key, row.value.as_slice())?;
                }
            }
        }
        // reason: a kill discards the reception with its directory; flushing every commit keeps
        // redb's in-memory record of the pages non-durable commits allocate from growing.
        crate::sync::commit(write, &self.writes)
    }

    /// Exposes the immutable rows to positioning or adoption.
    pub fn complete(self) -> Result<Completed, StoreError> {
        let Self { db, writes: _, header, directory } = self;
        let read = db.begin_read()?;
        let main = read.open_table(MAIN)?;
        let children = read.open_table(CHILDREN)?;
        Ok(Completed { main, children, _db: db, header, directory })
    }
}

/// A complete reception bound to its header; readers share it.
pub struct Completed {
    // Fields drop in order: the tables, then their database, then the directory holding it.
    main: MainTable,
    children: ChildTable,
    _db: redb::Database,
    header: Header,
    #[expect(
        dead_code,
        reason = "keeps the reception's temporary directory alive until the database drops"
    )]
    directory: tempfile::TempDir,
}

impl fmt::Debug for Completed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Completed")
            .field("number", &self.header.number)
            .field("root", &self.header.state_root)
            .finish_non_exhaustive()
    }
}

fn main_rows(table: &MainTable, start: &Bound<&[u8]>) -> Result<Stream, StoreError> {
    let range = table.range::<&[u8]>((*start, Bound::Unbounded))?;
    Ok(Box::new(range.map(|entry| {
        entry.map(|(key, value)| row(key.value(), &value.value())).map_err(StoreError::from)
    })))
}

/// An owned row of `key` and its stored `value`.
fn row(key: &[u8], value: &StorageBytes<&[u8]>) -> StoredRow {
    StoredRow {
        key: Vec::from(key),
        value: StorageBytes { hashed: value.hashed, bytes: Vec::from(value.bytes) },
    }
}

fn child_rows(
    table: &ChildTable,
    child: &[u8; ROOT_BYTES],
    start: &Bound<&[u8]>,
) -> Result<Stream, StoreError> {
    let root = *child;
    let lower = match *start {
        Bound::Included(key) => Bound::Included(ChildKey { root, key }),
        Bound::Excluded(key) => Bound::Excluded(ChildKey { root, key }),
        Bound::Unbounded => Bound::Included(ChildKey { root, key: &[] }),
    };
    let range = table.range::<ChildKey<'_>>((lower, Bound::Unbounded))?;
    Ok(Box::new(
        range
            .take_while(move |entry| !matches!(entry, Ok((key, _)) if key.value().root != root))
            .map(|entry| {
                entry
                    .map(|(key, value)| row(key.value().key, &value.value()))
                    .map_err(StoreError::from)
            }),
    ))
}

impl Completed {
    /// The authenticated header whose state root the rows were verified against.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// Every main row in key order, each child trie's rows following the row naming it.
    pub(crate) fn rows(&self) -> Result<Rows<'_>, StoreError> {
        Ok(Rows { main: main_rows(&self.main, &Bound::Unbounded)?, child: None, completed: self })
    }

    /// The rows of one trie from `start`, in key order.
    pub(crate) fn trie(
        &self,
        child: Option<&ChildInfo>,
        start: &Bound<&[u8]>,
    ) -> Result<Stream, StoreError> {
        match child {
            None => main_rows(&self.main, start),
            Some(child) => child_rows(&self.children, &self.root_of(child)?, start),
        }
    }

    /// The root of `child`, the empty trie's when the main trie names none.
    pub(crate) fn root_of(&self, child: &ChildInfo) -> Result<[u8; ROOT_BYTES], StoreError> {
        match self.main.get(child.prefixed_storage_key().as_slice())? {
            Some(value) => Ok(crate::execution::trie::child_root(value.value().bytes)?.0),
            None => Ok(shukuzo_core::merkle::EMPTY_TRIE_ROOT.0),
        }
    }

    pub(crate) fn value(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        Ok(match child {
            None => self.main.get(key)?.map(|value| Vec::from(value.value().bytes)),
            Some(child) => self
                .children
                .get(ChildKey { root: self.root_of(child)?, key })?
                .map(|value| Vec::from(value.value().bytes)),
        })
    }

    fn next_key(
        &self,
        child: Option<&ChildInfo>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, StoreError> {
        self.trie(child, &Bound::Excluded(key))?
            .next()
            .map(|row| row.map(|row| row.key))
            .transpose()
    }

    /// The root of one trie's rows after `delta`, each changed value in `version`'s form.
    fn rebuilt<'delta, I: Iterator<Item = (&'delta [u8], Option<&'delta [u8]>)>>(
        &self,
        child: Option<&ChildInfo>,
        delta: I,
        version: StateVersion,
    ) -> Result<H256, StoreError> {
        let mut delta: Vec<_> = delta.collect();
        crate::unfinalized::normalize(&mut delta, core::mem::swap);
        let threshold = version
            .state_value_threshold()
            .map(|threshold| usize::try_from(threshold).expect("a state threshold fits in usize"));
        let changes = delta.into_iter().map(|(key, value)| changed(threshold, key, value));
        let mut rows = self.trie(child, &Bound::Unbounded)?.peekable();
        let mut changes = changes.peekable();
        let merged = core::iter::from_fn(move || {
            // Bound: each pass consumes a `changes` removal until a row, error or `None` returns.
            loop {
                let order = match (rows.peek(), changes.peek()) {
                    (None, None) => return None,
                    (Some(Err(_)), _) | (Some(Ok(_)), None) => return rows.next(),
                    (Some(Ok(stored)), Some(changed)) => stored.key.cmp(&changed.key),
                    (None, Some(_)) => Ordering::Greater,
                };
                match order {
                    Ordering::Less => return rows.next(),
                    Ordering::Equal => {
                        let _ = rows.next();
                    }
                    Ordering::Greater => {}
                }
                let Changed { key, value } =
                    changes.next().expect("the peek above returned a change");
                if let Some(value) = value {
                    return Some(Ok(StoredRow { key, value }));
                }
            }
        });
        let mut root = trie_db::TrieRoot::<sp_trie::LayoutV1<BlakeTwo256>>::default();
        stored::build(merged, &mut root)
    }
}

/// A changed key with its new value in stored form, or `None` for a removal.
struct Changed {
    key: Vec<u8>,
    value: Option<StorageBytes<Vec<u8>>>,
}

/// The change of `key` to `value`; values at least `threshold` long are hashed.
fn changed(threshold: Option<usize>, key: &[u8], value: Option<&[u8]>) -> Changed {
    let value = value.map(|value| StorageBytes {
        hashed: threshold.is_some_and(|threshold| value.len() >= threshold),
        bytes: Vec::from(value),
    });
    Changed { key: Vec::from(key), value }
}

/// The rows of a complete reception: each main row, then the child rows its root names.
pub(crate) struct Rows<'completed> {
    main: Stream,
    child: Option<(ChildInfo, Stream)>,
    completed: &'completed Completed,
}

impl Iterator for Rows<'_> {
    type Item = Result<crate::Row, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some((child, rows)) = &mut self.child {
            match rows.next() {
                Some(Ok(StoredRow { key, value })) => {
                    return Some(Ok(crate::Row { child: Some(child.clone()), key, value }));
                }
                Some(Err(error)) => {
                    self.child = None;
                    return Some(Err(error));
                }
                None => self.child = None,
            }
        }
        let StoredRow { key, value } = match self.main.next()? {
            Ok(row) => row,
            Err(error) => return Some(Err(error)),
        };
        if let Some(storage) =
            key.strip_prefix(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        {
            let rows = crate::execution::trie::child_root(&value.bytes)
                .and_then(|root| child_rows(&self.completed.children, &root.0, &Bound::Unbounded));
            match rows {
                Ok(rows) => self.child = Some((ChildInfo::new_default(storage), rows)),
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(crate::Row { child: None, key, value }))
    }
}

fn reported(error: &StoreError) -> DefaultError {
    shukuzo_core::error::report(error)
}

/// An iteration over one trie of a complete reception.
pub struct PoolIter {
    rows: Option<Stream>,
    prefix: Vec<u8>,
    complete: bool,
}

impl fmt::Debug for PoolIter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolIter")
            .field("prefix", &self.prefix)
            .field("complete", &self.complete)
            .finish_non_exhaustive()
    }
}

impl PoolIter {
    fn step(&mut self) -> Option<Result<StoredRow, DefaultError>> {
        match self.rows.as_mut()?.next() {
            Some(Ok(row)) if row.key.starts_with(&self.prefix) => Some(Ok(row)),
            Some(Err(error)) => {
                self.rows = None;
                Some(Err(reported(&error)))
            }
            Some(Ok(_)) | None => {
                self.rows = None;
                self.complete = true;
                None
            }
        }
    }
}

impl StorageIterator<BlakeTwo256> for PoolIter {
    type Backend = Completed;
    type Error = DefaultError;

    fn next_key(&mut self, _backend: &Completed) -> Option<Result<Vec<u8>, DefaultError>> {
        self.step().map(|row| row.map(|row| row.key))
    }

    fn next_pair(
        &mut self,
        _backend: &Completed,
    ) -> Option<Result<(Vec<u8>, Vec<u8>), DefaultError>> {
        self.step().map(|row| row.map(|row| (row.key, row.value.bytes)))
    }

    fn was_complete(&self) -> bool {
        self.complete
    }
}

/// The received state answers runtime calls before the client imports it, as BABE's
/// configuration call at a warp target does. Roots are rebuilt from the rows in their received
/// form; no trie nodes are kept, so the closest Merkle value, which no host function reads, is
/// refused.
impl Backend<BlakeTwo256> for Completed {
    type Error = DefaultError;
    type TrieBackendStorage = sp_trie::MemoryDB<BlakeTwo256>;
    type RawIter = PoolIter;

    fn storage(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DefaultError> {
        self.value(None, key).map_err(|error| reported(&error))
    }

    fn storage_hash(&self, key: &[u8]) -> Result<Option<H256>, DefaultError> {
        Ok(self.storage(key)?.map(|value| BlakeTwo256::hash(&value)))
    }

    fn closest_merkle_value(
        &self,
        _: &[u8],
    ) -> Result<Option<sp_trie::MerkleValue<H256>>, DefaultError> {
        Err(String::from("a received state keeps no trie nodes"))
    }

    fn child_closest_merkle_value(
        &self,
        _: &ChildInfo,
        _: &[u8],
    ) -> Result<Option<sp_trie::MerkleValue<H256>>, DefaultError> {
        Err(String::from("a received state keeps no trie nodes"))
    }

    fn child_storage(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DefaultError> {
        self.value(Some(child_info), key).map_err(|error| reported(&error))
    }

    fn child_storage_hash(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<H256>, DefaultError> {
        Ok(self.child_storage(child_info, key)?.map(|value| BlakeTwo256::hash(&value)))
    }

    fn next_storage_key(&self, key: &[u8]) -> Result<Option<Vec<u8>>, DefaultError> {
        self.next_key(None, key).map_err(|error| reported(&error))
    }

    fn next_child_storage_key(
        &self,
        child_info: &ChildInfo,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, DefaultError> {
        self.next_key(Some(child_info), key).map_err(|error| reported(&error))
    }

    fn storage_root<'delta>(
        &self,
        delta: impl Iterator<Item = (&'delta [u8], Option<&'delta [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, BackendTransaction<BlakeTwo256>) {
        match self.rebuilt(None, delta, state_version) {
            // reason: a received state is never committed through this backend; the store adopts
            // its rows, so the root alone answers the call.
            Ok(root) => (root, BackendTransaction::default()),
            Err(error) => crate::state::backend::refuse(&format!(
                "storage_root: {}",
                shukuzo_core::error::report(&error)
            )),
        }
    }

    fn child_storage_root<'delta>(
        &self,
        child_info: &ChildInfo,
        delta: impl Iterator<Item = (&'delta [u8], Option<&'delta [u8]>)>,
        state_version: StateVersion,
    ) -> (H256, bool, BackendTransaction<BlakeTwo256>) {
        match self.rebuilt(Some(child_info), delta, state_version) {
            // reason: a received state is never committed through this backend; the store adopts
            // its rows, so the root and emptiness flag alone answer the call.
            Ok(root) => {
                (root, root == shukuzo_core::merkle::EMPTY_TRIE_ROOT, BackendTransaction::default())
            }
            Err(error) => crate::state::backend::refuse(&format!(
                "child_storage_root: {}",
                shukuzo_core::error::report(&error)
            )),
        }
    }

    fn raw_iter(&self, args: IterArgs<'_>) -> Result<PoolIter, DefaultError> {
        let prefix = match args.prefix {
            Some(prefix) => Vec::from(prefix),
            None => Vec::new(),
        };
        // A start below the prefix begins at the prefix, as the SDK's raw iterator does.
        let start = match args.start_at {
            Some(start) if start < prefix.as_slice() => Bound::Included(prefix.as_slice()),
            Some(start) if args.start_at_exclusive => Bound::Excluded(start),
            Some(start) => Bound::Included(start),
            None => Bound::Included(prefix.as_slice()),
        };
        let rows = self.trie(args.child_info.as_ref(), &start).map_err(|error| reported(&error))?;
        Ok(PoolIter { rows: Some(rows), prefix, complete: false })
    }

    fn register_overlay_stats(&self, _: &StateMachineStats) {}

    fn usage_info(&self) -> UsageInfo {
        UsageInfo::empty()
    }
}

#[cfg(any(test, feature = "testing"))]
mod testing;
#[cfg(test)]
pub(crate) mod tests;
