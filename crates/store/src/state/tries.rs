//! The tries of the drained state, built at open: from the dense head rows at the applied block,
//! then updated by every key the indexed segments after it wrote, with its last version at or
//! before the drained block.

use core::iter;
use core::ops::Bound;
use std::collections::BTreeMap;
use std::sync::Arc;

use redb::{AccessGuard, ReadableTable, TableDefinition, TableHandle as _};
use shukuzo_core::merkle::{Entry, MerkleValues, StorageBytes};
use sp_core::H256;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_storage::{ChildInfo, StateVersion, well_known_keys};

use crate::StoreError;
use crate::nodes::head::{Head, HeadTrie, Payload, Rows, Trie, Write, Written};
use crate::state::flat::{self, Held, Row};
use crate::store::view::View;
use crate::store::{Published, Stored};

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
pub(crate) fn stored<K: redb::Key + 'static, V: ReadableTable<K, &'static [u8]>>(
    values: &V,
    key: K::SelfType<'_>,
    row: &Row<'_>,
) -> Result<Payload, StoreError> {
    if let Some(payload) = row_payload(row) {
        return Ok(payload);
    }
    let value = flat::value(values, key, row)?;
    Ok(Payload::Inline(Box::from(value.get().bytes)))
}

/// One row of a head table that holds its rows as `R`, as its iterator yields it.
type HeadEntry<'guard, K, R> =
    Result<(AccessGuard<'guard, K>, AccessGuard<'guard, R>), redb::StorageError>;

/// How a head table holds its rows: as the stored bytes, admitted as they are read, or as the
/// rows a write in this transaction put.
trait HeadRow: redb::Value + 'static {
    /// The row `value` holds.
    fn row(value: Self::SelfType<'_>) -> Result<Row<'_>, StoreError>;
}

impl HeadRow for Row<'static> {
    fn row(value: Self::SelfType<'_>) -> Result<Row<'_>, StoreError> {
        Ok(value)
    }
}

impl HeadRow for Stored<Row<'static>> {
    fn row(value: Self::SelfType<'_>) -> Result<Row<'_>, StoreError> {
        flat::admitted(value)
    }
}

/// The head's main row `found` as the trie holds it.
fn main_row<R: HeadRow, V: ReadableTable<&'static [u8], &'static [u8]>>(
    values: &V,
    found: HeadEntry<'_, &'static [u8], R>,
) -> Result<(Vec<u8>, Payload), StoreError> {
    let (key, row) = found?;
    let key = key.value();
    Ok((Vec::from(key), stored(values, key, &R::row(row.value())?)?))
}

/// A row of the child trie under the prefixed storage key `child`, as the trie holds it.
struct ChildRow {
    child: Vec<u8>,
    row: (Vec<u8>, Payload),
}

/// The head's child row `found`.
fn child_row<R: HeadRow, V: ReadableTable<(&'static [u8], &'static [u8]), &'static [u8]>>(
    values: &V,
    found: HeadEntry<'_, (&'static [u8], &'static [u8]), R>,
) -> Result<ChildRow, StoreError> {
    let (key, row) = found?;
    let key = key.value();
    Ok(ChildRow {
        child: Vec::from(key.0),
        row: (Vec::from(key.1), stored(values, key, &R::row(row.value())?)?),
    })
}

/// The main head rows `head` holds, with the long values `values` holds.
struct MainRows<'tables, H, V> {
    head: &'tables H,
    values: &'tables V,
}

impl<H: ReadableTable<&'static [u8], Row<'static>>, V: ReadableTable<&'static [u8], &'static [u8]>>
    Rows for MainRows<'_, H, V>
{
    fn first(
        &self,
        path: &[u8],
        nibbles: usize,
        after: Option<&[u8]>,
    ) -> Result<Option<(Vec<u8>, Payload)>, StoreError> {
        let (start, end) = crate::nodes::head::bounds(path, nibbles, after);
        let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
        let Some(found) = self.head.range::<&[u8]>(bounds)?.next() else { return Ok(None) };
        let (key, row) = found?;
        let key = key.value();
        Ok(Some((Vec::from(key), stored(self.values, key, &row.value())?)))
    }

    fn value(&self, key: &[u8]) -> Result<Vec<u8>, StoreError> {
        let row = self.head.get(key)?.ok_or(StoreError::MissingRecord)?;
        Ok(Vec::from(flat::value(self.values, key, &row.value())?.get().bytes))
    }

    fn collect(&self, path: &[u8], nibbles: usize) -> Result<Vec<(Vec<u8>, Payload)>, StoreError> {
        let (start, end) = crate::nodes::head::bounds(path, nibbles, None);
        let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
        let mut rows = Vec::new();
        for found in self.head.range::<&[u8]>(bounds)? {
            let (key, row) = found?;
            let key = key.value();
            rows.push((Vec::from(key), stored(self.values, key, &row.value())?));
        }
        Ok(rows)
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

    fn collect(&self, path: &[u8], nibbles: usize) -> Result<Vec<(Vec<u8>, Payload)>, StoreError> {
        let child = self.child;
        let (start, end) = crate::nodes::head::bounds(path, nibbles, None);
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
        let mut rows = Vec::new();
        for found in self.view.child_head()?.range::<(&[u8], &[u8])>((start, end))? {
            let (key, row) = found?;
            let key = key.value();
            if key.0 != child {
                break;
            }
            rows.push((Vec::from(key.1), stored(self.view.child_values()?, key, &row.value())?));
        }
        Ok(rows)
    }
}

/// The head of the trie `main` and the tries of `child_rows`, the rows of each child in one run:
/// the child table orders its keys by child first.
fn build<C: Iterator<Item = Result<ChildRow, StoreError>>>(
    main: Trie,
    child_rows: C,
) -> Result<Head, StoreError> {
    let mode = main.mode();
    let mut rows = child_rows.peekable();
    let mut children = BTreeMap::new();
    // Bound: each pass consumes one child's first row and its contiguous run until `rows` is exhausted.
    while let Some(found) = rows.next() {
        let ChildRow { child, row } = found?;
        let run = iter::once(Ok(row)).chain(iter::from_fn(|| {
            rows.next_if(|next| match next {
                Ok(next) => next.child == child,
                Err(_) => true,
            })
            .map(|next| next.map(|later| later.row))
        }));
        let trie = Trie::build(run, mode)?;
        let child = child
            .strip_prefix(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
            .ok_or(StoreError::RecordMismatch)?;
        let _ = children.insert(Vec::from(child), trie);
    }
    Ok(Head { main, children: Arc::new(children) })
}

/// The tries of the dense head the state database read by `read` holds at the applied block,
/// each row admitted as it is read.
pub(crate) fn dense(read: &redb::ReadTransaction, mode: HeadTrie) -> Result<Head, StoreError> {
    let values = read.open_table(flat::MAIN.values)?;
    let head = read.open_table(TableDefinition::<&'static [u8], Stored<Row<'static>>>::new(
        flat::MAIN.head.name(),
    ))?;
    let child_values = read.open_table(flat::CHILDREN.values)?;
    let child_head = read.open_table(TableDefinition::<
        (&'static [u8], &'static [u8]),
        Stored<Row<'static>>,
    >::new(flat::CHILDREN.head.name()))?;
    let main = Trie::divided(
        |start, end| {
            let bounds = (start.as_ref().map(Vec::as_slice), end.as_ref().map(Vec::as_slice));
            Ok(head.range::<&[u8]>(bounds)?)
        },
        |found| main_row(&values, found),
        mode,
    )?;
    build(main, child_head.iter()?.map(|found| child_row(&child_values, found)))
}

/// The tries of rows streamed into the state database by an import.
pub(crate) fn imported(flat: &flat::Tables<'_>, mode: HeadTrie) -> Result<Head, StoreError> {
    let (main, children) = (&flat.main, &flat.children);
    build(
        Trie::build(main.head.iter()?.map(|found| main_row(&main.values, found)), mode)?,
        children.head.iter()?.map(|found| child_row(&children.values, found)),
    )
}

/// Checks each child root and reads the main trie's Merkle values from the imported rows.
pub(crate) fn merkle(flat: &flat::Tables<'_>, head: &Head) -> Result<MerkleValues, StoreError> {
    let main = &flat.main;
    check_child_roots(head, main)?;
    head.main.merkle(&MainRows { head: &main.head, values: &main.values })
}

/// Refuses a head whose main state names a child root its child rows do not hash to, or that
/// holds child rows no main row names.
fn check_child_roots(head: &Head, main: &flat::Trie<'_, &'static [u8]>) -> Result<(), StoreError> {
    let mut named: usize = 0;
    for found in main.head.range(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX..)? {
        let (key, row) = found?;
        let key = key.value();
        let Some(child) = key.strip_prefix(well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
        else {
            break;
        };
        let trie = head.children.get(child);
        named += usize::from(trie.is_some());
        let root = trie.map(Trie::root).copied().unwrap_or(shukuzo_core::merkle::EMPTY_TRIE_ROOT);
        if flat::value(&main.values, key, &row.value())?.get().bytes != root.as_bytes() {
            return Err(StoreError::ChildRootMismatch);
        }
    }
    if named != head.children.len() {
        return Err(StoreError::MissingChildRoot);
    }
    Ok(())
}

/// The tries of the drained state at `block` and its Merkle values: `dense`, the tries of the
/// dense head `published`'s view holds at the applied block, with each key the key indexes of
/// `published` hold set to its last version at or before `block`, a later range's replacing an
/// earlier one's.
pub(crate) fn drained(
    dense: Head,
    published: &Published,
    chain: &H256,
    block: u32,
) -> Result<(Head, MerkleValues), StoreError> {
    let mut written = BTreeMap::<Option<Vec<u8>>, BTreeMap<_, _>>::new();
    for index in published.indexes.values() {
        for (entry, keys) in index.entries() {
            let trie = match entry {
                Entry::Main(_) => None,
                Entry::Child(child) => Some(Vec::from(&**child)),
                Entry::Extrinsics | Entry::Index(_) => continue,
            };
            let versions = written.entry(trie).or_insert(BTreeMap::new());
            crate::close::apply::latest(published, chain, entry, keys, block, |key, value, _| {
                let _ = versions.insert(Vec::from(key), value.map(StorageBytes::into_owned));
                Ok(())
            })?;
        }
    }
    let view = &*published.view;
    let Head { mut main, children } = dense;
    let mut children = Arc::unwrap_or_clone(children);
    let main_rows = MainRows { head: view.head()?, values: view.values()? };
    let mut writes = Vec::new();
    for (child, versions) in written {
        match child {
            None => (main, writes) = applied(&main, versions, &main_rows)?,
            Some(child) => {
                let info = ChildInfo::new_default(&child);
                let trie = match children.remove(&child) {
                    Some(trie) => trie,
                    None => Trie::empty(main.mode()),
                };
                let prefixed = info.prefixed_storage_key().into_inner();
                let rows = ChildRows { view, child: &prefixed };
                let (trie, _) = applied(&trie, versions, &rows)?;
                if *trie.root() != shukuzo_core::merkle::EMPTY_TRIE_ROOT {
                    let _ = children.insert(child, trie);
                }
            }
        }
    }
    // reason: each written value records its form, so the version is unused.
    let rows = Written { writes: &writes, version: StateVersion::V1, rows: &main_rows };
    let merkle = main.merkle(&rows)?;
    Ok((Head { main, children: Arc::new(children) }, merkle))
}

/// Keys with the values written to them, `None` for a removal, as a state stores each value.
type Writes = Vec<(Vec<u8>, Option<StorageBytes<Vec<u8>>>)>;

/// `trie`, whose rows `rows` holds, with each key of `versions` set to its version; with those
/// writes. A key absent from both is no write: trie-db's removal of an absent key may take
/// another key's value.
fn applied<R: Rows>(
    trie: &Trie,
    versions: BTreeMap<Vec<u8>, Option<StorageBytes<Vec<u8>>>>,
    rows: &R,
) -> Result<(Trie, Writes), StoreError> {
    let mut values = Vec::with_capacity(versions.len());
    for (key, value) in versions {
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
        .map(|(key, value)| Write {
            key,
            value: value.as_ref().map(|value| crate::nodes::head::stored(&value.as_slice())),
        })
        .collect();
    let (trie, replaced) = trie.update(&writes, rows)?;
    if !replaced.taken.is_empty() {
        return Err(StoreError::RecordMismatch);
    }
    Ok((trie, values))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use hash_db::HashDB as _;
    use redb::{
        ReadableDatabase as _, ReadableTableMetadata as _, TableDefinition, TableHandle as _,
    };
    use shukuzo_core::merkle::testing::RawRow;
    use shukuzo_core::merkle::{self, Entry, Key, MerkleValues, StorageBytes};
    use sp_runtime::traits::{BlakeTwo256, Hash as _};
    use sp_storage::{ChildInfo, StateVersion};
    use sp_trie::{LayoutV1, MemoryDB, TrieDBBuilder};
    use trie_db::TrieDBNodeIterator;

    use crate::StoreError;
    use crate::state::flat::{self, History, Row};
    use crate::store::Stored;

    /// Three child tries of three, two and one rows, in their order in the child table. Each
    /// child's rows are, in order, a hashed long value, a long value held inline and a short one.
    fn children() -> [(ChildInfo, Vec<RawRow>); 3] {
        let rows = |count: u8| {
            (0..count)
                .map(|index| RawRow {
                    key: vec![index; 3],
                    value: StorageBytes {
                        hashed: index == 0,
                        bytes: vec![index; if index == 2 { 8 } else { 40 }],
                    },
                })
                .collect()
        };
        [
            (ChildInfo::new_default(b"a"), rows(3)),
            (ChildInfo::new_default(b"b"), rows(2)),
            (ChildInfo::new_default(b"c"), rows(1)),
        ]
    }

    /// A state database in `directory` that holds the rows of `children` and no main row.
    fn database(directory: &Path, children: &[(ChildInfo, Vec<RawRow>)]) -> redb::Database {
        let database = redb::Database::create(directory.join("state.redb")).unwrap();
        let write = database.begin_write().unwrap();
        let mut tables = flat::Tables::open(&write).unwrap();
        for (child, rows) in children {
            for RawRow { key, value } in rows {
                flat::tests::set(
                    &mut tables.children,
                    &(child.prefixed_storage_key().as_slice(), key.as_slice()),
                    Some(value.as_slice()),
                    History::at(0),
                );
            }
        }
        drop(tables);
        write.commit().unwrap();
        database
    }

    /// For long values held inline, hashed, and both, the tries and Merkle values of an imported
    /// state equal the memory builder's.
    #[test]
    fn imported_state_matches_the_memory_builder() {
        for layout in 0..3 {
            let directory = shukuzo_test_utils::directory::scratch();
            let database = redb::Database::create(directory.path().join("state.redb")).unwrap();
            let transaction = database.begin_write().unwrap();
            let mut flat = flat::Tables::open(&transaction).unwrap();
            let head =
                crate::state::tries::imported(&flat, crate::nodes::head::HeadTrie::Full).unwrap();
            let empty = crate::state::tries::merkle(&flat, &head).unwrap();
            assert_eq!(empty.elements(), []);
            assert_eq!(empty.root(), merkle::EMPTY_TRIE_ROOT);
            let (state, children) = (&mut flat.main, &mut flat.children);
            let data = [
                (Vec::new(), vec![1; 80]),
                (vec![0x10], vec![2; 96]),
                ([vec![0x10; 32], vec![0]].concat(), vec![3; 64]),
                ([vec![0x10; 32], vec![1]].concat(), vec![4; 65]),
                (vec![0x11], vec![5; 8]),
                (vec![0x11; 32], vec![6; 64]),
                ([vec![0x11; 32], vec![1]].concat(), vec![7; 31]),
                ([vec![0x11; 31], vec![0x12]].concat(), vec![8; 32]),
                (vec![0x12], Vec::new()),
                ([vec![0x11; 32], vec![0]].concat(), vec![6; 64]),
                (b":code".to_vec(), vec![8; 64]),
                (vec![0x20; 31], vec![9; 96]),
                ([vec![0x20; 32], vec![0]].concat(), vec![10; 64]),
                (vec![0x80; 32], vec![11; 64]),
                ([vec![0x80; 32], vec![0]].concat(), vec![12; 64]),
                (vec![0xFF; 31], vec![13; 64]),
            ];
            let mut rows = Vec::new();
            for (index, (key, value)) in data.into_iter().enumerate() {
                let hashed = value.len() >= 33
                    && match layout {
                        0 => false,
                        1 => true,
                        _ => index % 2 == 0,
                    };
                flat::tests::set(
                    state,
                    &key.as_slice(),
                    Some(StorageBytes { hashed, bytes: value.as_slice() }),
                    History::at(0),
                );
                rows.push(RawRow { key, value: StorageBytes { hashed, bytes: value } });
            }
            let child_rows = (0..32_u8)
                .map(|index| RawRow {
                    key: vec![index; 2],
                    value: StorageBytes { hashed: index % 2 == 0, bytes: vec![index; 64] },
                })
                .collect::<Vec<_>>();
            let mut roots = Vec::new();
            for child in [
                ChildInfo::new_default(b"a"),
                ChildInfo::new_default(b"a0"),
                ChildInfo::new_default(b"ab"),
            ] {
                let child_rows =
                    if child.storage_key() == b"a0" { &[][..] } else { child_rows.as_slice() };
                let mut nodes = MemoryDB::<BlakeTwo256>::default();
                let root = merkle::testing::rebuild(&mut nodes, child_rows).unwrap();
                flat::tests::set(
                    state,
                    &child.prefixed_storage_key().as_slice(),
                    Some(StorageBytes::inline(root.as_bytes())),
                    History::at(0),
                );
                rows.push(RawRow {
                    key: child.prefixed_storage_key().to_vec(),
                    value: StorageBytes { hashed: false, bytes: root.as_bytes().to_vec() },
                });
                for RawRow { key, value } in child_rows {
                    flat::tests::set(
                        children,
                        &(child.prefixed_storage_key().as_slice(), key.as_slice()),
                        Some(value.as_slice()),
                        History::at(0),
                    );
                }
                if !child_rows.is_empty() {
                    roots.push((Vec::from(child.storage_key()), root));
                }
            }
            rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
            assert_eq!(state.head.len().unwrap(), rows.len() as u64);
            let (memory, nodes) = crate::state::tests::merkle(state).unwrap();
            let head =
                crate::state::tries::imported(&flat, crate::nodes::head::HeadTrie::Full).unwrap();
            let actual = crate::state::tries::merkle(&flat, &head).unwrap();
            let compact =
                crate::state::tries::imported(&flat, crate::nodes::head::HeadTrie::Compact)
                    .unwrap();
            assert_eq!(
                actual.encode(),
                crate::state::tries::merkle(&flat, &compact).unwrap().encode(),
                "layout {layout}"
            );
            assert_eq!(memory.encode(), actual.encode());
            let mut reference = MemoryDB::<BlakeTwo256>::default();
            let root = merkle::testing::rebuild(&mut reference, &rows).unwrap();
            if layout < 2 {
                assert_eq!(
                    root,
                    BlakeTwo256::trie_root(
                        rows.iter().map(|row| (row.key.clone(), row.value.bytes.clone())).collect(),
                        if layout == 0 { StateVersion::V0 } else { StateVersion::V1 }
                    )
                );
            }
            let trie = TrieDBBuilder::<LayoutV1<BlakeTwo256>>::new(&reference, &root).build();
            let mut elements: Vec<merkle::Row> = Vec::new();
            for RawRow { key, value: StorageBytes { hashed, bytes: value } } in &rows {
                let entry = Entry::of(key).into_owned();
                if elements.last().is_some_and(|previous| previous.entry == entry) {
                    continue;
                }
                let (hashed, value) = match &entry {
                    Key::Short(_) => (
                        *hashed,
                        if *hashed {
                            BlakeTwo256::hash(value).as_bytes().to_vec()
                        } else {
                            value.clone()
                        },
                    ),
                    Key::Prefix(_) | Key::ChildRoots => {
                        let mut nodes = TrieDBNodeIterator::new(&trie).unwrap();
                        nodes.prefix(entry.bytes()).unwrap();
                        (false, nodes.next().unwrap().unwrap().2.data().to_vec())
                    }
                };
                elements.push(merkle::Row { entry, value: StorageBytes { hashed, bytes: value } });
            }
            let expected = MerkleValues::try_new(elements).unwrap();

            assert_eq!(
                nodes.get(&root, hash_db::EMPTY_PREFIX),
                reference.get(&root, hash_db::EMPTY_PREFIX)
            );
            for row in &rows {
                assert_eq!(
                    sp_trie::read_trie_value::<LayoutV1<BlakeTwo256>, _>(
                        &nodes, &root, &row.key, None, None
                    )
                    .unwrap()
                    .as_ref(),
                    Some(&row.value.bytes)
                );
            }
            assert_eq!(actual.root(), root, "layout {layout}");
            assert_eq!(actual.root(), expected.root(), "layout {layout}");
            assert_eq!(actual.encode(), expected.encode(), "layout {layout}");
            for index in 0..actual.elements().len() {
                assert_eq!(actual.depth(index), expected.depth(index), "layout {layout}");
            }
            let built: Vec<_> =
                head.children.iter().map(|(child, trie)| (child.clone(), *trie.root())).collect();
            assert_eq!(built, roots, "layout {layout}");
        }
    }

    #[test]
    fn dense_refuses_a_malformed_row_inside_a_child_run() {
        let directory = shukuzo_test_utils::directory::scratch();
        let children = children();
        let database = database(directory.path(), &children);
        let (child, rows) = &children[1];
        let write = database.begin_write().unwrap();
        let head = TableDefinition::<(&'static [u8], &'static [u8]), Stored<Row<'static>>>::new(
            flat::CHILDREN.head.name(),
        );
        // The flag byte has an undefined bit.
        let _ = write
            .open_table(head)
            .unwrap()
            .insert(
                (child.prefixed_storage_key().as_slice(), rows[1].key.as_slice()),
                [4, 29, 0, 0, 0, 0, 255].as_slice(),
            )
            .unwrap();
        write.commit().unwrap();
        let refused = crate::state::tries::dense(
            &database.begin_read().unwrap(),
            crate::nodes::head::HeadTrie::Compact,
        )
        .map(drop);
        assert!(matches!(refused, Err(StoreError::MalformedRecord)), "{refused:?}");
    }
}
