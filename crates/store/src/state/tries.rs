//! The tries of the drained state, built at open: from the dense head rows at the applied block,
//! then updated by every key the indexed segments after it wrote, read at the drained block.

use core::ops::Bound;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use redb::{AccessGuard, ReadableTable as _, TableDefinition, TableHandle as _};
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX;
use sp_storage::{ChildInfo, StateVersion};

use crate::StoreError;
use crate::nodes::head::{Head, Payload, Rows, Trie, Write, Written};
use crate::state::FlatStorage;
use crate::state::flat::{self, ChildKey, Held, MainKey, Row};
use crate::store::Stored;
use crate::store::view::{ValueTable, View};

/// The row's value as the trie holds it when the head row answers alone: a stored value hash for
/// a hashed long value, or an inline value. Returns `None` only for a long value the trie keeps
/// inline, whose bytes live in `values`.
pub(crate) fn row_payload(row: &Row<'_>) -> Option<Payload> {
    match row.held {
        Held::Out(hash) if row.hashed => Some(Payload::Hashed(H256(*hash))),
        Held::Inline(bytes) if row.hashed => Some(Payload::Hashed(BlakeTwo256::hash(bytes))),
        Held::Inline(bytes) => Some(Payload::Inline(Box::from(bytes))),
        Held::Out(_) => None,
    }
}

/// A head row's value as the trie holds it: a stored value hash is the trie's, and `values` is
/// read only for a long value the trie keeps inline.
pub(crate) fn stored<K: redb::Key + 'static>(
    values: &ValueTable<K>,
    key: K::SelfType<'_>,
    row: &Row<'_>,
) -> Result<Payload, StoreError> {
    if let Some(payload) = row_payload(row) {
        return Ok(payload);
    }
    let value = flat::value(values, key, row)?;
    Ok(Payload::Inline(Box::from(value.get().bytes)))
}

/// One row of the dense head's main table as its iterator yields it.
type HeadEntry<'guard> = Result<
    (AccessGuard<'guard, MainKey>, AccessGuard<'guard, Stored<Row<'static>>>),
    redb::StorageError,
>;

/// The dense head's main row `found` as the trie holds it, admitted as it is read.
fn main_row(
    values: &ValueTable<MainKey>,
    found: HeadEntry<'_>,
) -> Result<(Vec<u8>, Payload), StoreError> {
    let (key, row) = found?;
    let key = key.value();
    Ok((Vec::from(key), stored(values, key, &flat::admitted(row.value())?)?))
}

/// The dense head's main rows at the applied block.
struct MainRows<'view>(&'view View);

impl Rows for MainRows<'_> {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        let (start, end) = crate::nodes::head::bounds(path, nibbles, after);
        let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
        let Some(found) = self.0.head()?.range::<&[u8]>(bounds)?.next() else { return Ok(None) };
        let (key, row) = found?;
        let key = key.value();
        Ok(Some((Vec::from(key), stored(self.0.values()?, key, &row.value())?)))
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        let row = self.0.head()?.get(key)?.ok_or(StoreError::MissingRecord)?;
        Ok(Vec::from(flat::value(self.0.values()?, key, &row.value())?.get().bytes))
    }
}

/// The dense head's rows of one child trie at the applied block, under its prefixed storage key.
struct ChildRows<'view> {
    view: &'view View,
    child: &'view [u8],
}

impl Rows for ChildRows<'_> {
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        let child = self.child;
        let (start, end) = crate::nodes::head::bounds(path, nibbles, after);
        let start = match &start {
            Bound::Included(key) => Bound::Included((child, key.as_slice())),
            Bound::Excluded(key) => Bound::Excluded((child, key.as_slice())),
            Bound::Unbounded => Bound::Included((child, &[][..])),
        };
        let end = match &end {
            Bound::Included(key) => Bound::Included((child, key.as_slice())),
            Bound::Excluded(key) => Bound::Excluded((child, key.as_slice())),
            Bound::Unbounded => Bound::Unbounded,
        };
        let Some(found) = self.view.child_head()?.range::<(&[u8], &[u8])>((start, end))?.next()
        else {
            return Ok(None);
        };
        let (key, row) = found?;
        let key = key.value();
        if key.0 != child {
            return Ok(None);
        }
        Ok(Some((Vec::from(key.1), stored(self.view.child_values()?, key, &row.value())?)))
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        let stored = (self.child, key);
        let row = self.view.child_head()?.get(stored)?.ok_or(StoreError::MissingRecord)?;
        let value = flat::value(self.view.child_values()?, stored, &row.value())?;
        Ok(Vec::from(value.get().bytes))
    }
}

/// The tries of the dense head the state database read by `read` holds at the applied block,
/// each row admitted as it is read.
pub(crate) fn dense(read: &redb::ReadTransaction) -> Result<Head, StoreError> {
    let values = read.open_table(flat::MAIN.values)?;
    let head = read.open_table(TableDefinition::<MainKey, Stored<Row<'static>>>::new(
        flat::MAIN.head.name(),
    ))?;
    let main = Trie::build(head.iter()?.map(|found| main_row(&values, found)))?;
    let mut grouped = BTreeMap::<Vec<u8>, Vec<(Vec<u8>, Payload)>>::new();
    let child_values = read.open_table(flat::CHILDREN.values)?;
    let child_head = read.open_table(TableDefinition::<ChildKey, Stored<Row<'static>>>::new(
        flat::CHILDREN.head.name(),
    ))?;
    for found in child_head.iter()? {
        let (key, row) = found?;
        let key = key.value();
        let child = key
            .0
            .strip_prefix(DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            .ok_or(StoreError::RecordMismatch)?;
        let value = stored(&child_values, key, &flat::admitted(row.value())?)?;
        grouped.entry(Vec::from(child)).or_insert(Vec::new()).push((Vec::from(key.1), value));
    }
    let mut children = BTreeMap::new();
    for (child, rows) in grouped {
        let _ = children.insert(child, Trie::build(rows.into_iter().map(Ok))?);
    }
    Ok(Head { main, children: Arc::new(children) })
}

/// The tries of `state`, the drained state, and its Merkle values: `dense`, the tries of the
/// dense head `view` holds at the applied block, with every key the segments `indexes` indexes
/// after it wrote.
pub(crate) fn drained(
    dense: Head,
    view: &View,
    indexes: &crate::state::index::Indexes,
    state: &FlatStorage,
) -> Result<(Head, MerkleValues), StoreError> {
    let mut written = BTreeMap::<Option<Vec<u8>>, BTreeSet<Vec<u8>>>::new();
    for (_, index) in indexes.range(..) {
        for (entry, keys) in index.entries() {
            let trie = match entry {
                Entry::Main(_) => None,
                Entry::Child(child) => Some(Vec::from(&**child)),
                Entry::Extrinsics | Entry::Index(_) => continue,
            };
            written
                .entry(trie)
                .or_insert(BTreeSet::new())
                .extend(keys.keys().map(|key| Vec::from(&**key)));
        }
    }
    let Head { mut main, children } = dense;
    let mut children = Arc::unwrap_or_clone(children);
    let mut writes = Vec::new();
    for (child, keys) in written {
        match child {
            None => (main, writes) = applied(&main, keys, &MainRows(view), state, None)?,
            Some(child) => {
                let info = ChildInfo::new_default(&child);
                let trie = children.remove(&child).unwrap_or(Trie::EMPTY);
                let prefixed = info.prefixed_storage_key().into_inner();
                let rows = ChildRows { view, child: &prefixed };
                let (trie, _) = applied(&trie, keys, &rows, state, Some(&info))?;
                if *trie.root() != shukuzo_core::merkle::EMPTY_TRIE_ROOT {
                    let _ = children.insert(child, trie);
                }
            }
        }
    }
    // reason: each written value records its form, so the version is unused.
    let rows = Written { writes: &writes, version: StateVersion::V1, rows: &MainRows(view) };
    let merkle = main.merkle(&rows)?;
    Ok((Head { main, children: Arc::new(children) }, merkle))
}

/// Keys with the values written to them, `None` for a removal, as a state stores each value.
type Writes = Vec<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>;

/// `trie`, whose rows `rows` holds, with each of `keys` set to its value in `state`; with those
/// writes. A key absent from both is no write: trie-db's removal of an absent key may take
/// another key's value.
fn applied<R: Rows>(
    trie: &Trie,
    keys: BTreeSet<Vec<u8>>,
    rows: &R,
    state: &FlatStorage,
    child: Option<&ChildInfo>,
) -> Result<(Trie, Writes), StoreError> {
    let mut values = Vec::with_capacity(keys.len());
    for key in keys {
        let value = state.with_storage(child, &key, &mut |value| {
            Ok(value.map(|value| StorageBytes {
                hashed: value.hashed,
                bytes: value.bytes.into_owned(),
            }))
        })?;
        if value.is_none()
            && rows
                .first(&key, key.len() * 2, None)?
                .is_none_or(|(found, _)| found.as_slice() != key.as_slice())
        {
            continue;
        }
        values.push((key, value));
    }
    let writes: Vec<_> = values
        .iter()
        .map(|(key, value)| Write { key, value: value.as_ref().map(crate::nodes::head::stored) })
        .collect();
    let (trie, replaced) = trie.update(&writes, rows)?;
    if !replaced.taken.is_empty() {
        return Err(StoreError::RecordMismatch);
    }
    Ok((trie, values))
}
