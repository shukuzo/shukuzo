//! The upgrade of an earlier state database to the current layout: a layout 1 database's `state`
//! and `children` tables, which hold one row per key, a dead key's without a value, are rewritten
//! to the current tables; layouts 1 and 2 kept the head's branch nodes in `branches/1`, which the
//! head's tries in memory replace.

use redb::{ReadableTable as _, TableDefinition};
use shukuzo_core::merkle::StorageBytes;

use crate::StoreError;
use crate::state::flat::{History, LAYOUT, Tables, Trie};
use crate::store::view;

/// The layout with the old flat tables, which this module rewrites.
pub(crate) const FROM: u32 = 1;

/// The layout with the current flat tables and the head's branch nodes.
pub(crate) const BRANCHED: u32 = 2;

/// Layouts 1 and 2's branch nodes by SDK prefixed key, with their reference counts.
pub(crate) const BRANCHES: TableDefinition<'_, &'static [u8], (i32, &'static [u8])> =
    TableDefinition::new("branches/1");

const PRESENT: u8 = 1;
const HASHED: u8 = 2;
const PRESENT_HASHED: u8 = PRESENT | HASHED;

/// A layout 1 row as its stored bytes: `[flags: PRESENT | HASHED][block u32][ranges][value]`.
#[derive(Debug)]
pub(crate) struct Old;

impl redb::Value for Old {
    type SelfType<'bytes> = &'bytes [u8];
    type AsBytes<'bytes> = &'bytes [u8];

    fn fixed_width() -> Option<usize> {
        None
    }

    fn from_bytes<'bytes>(data: &'bytes [u8]) -> &'bytes [u8]
    where
        Self: 'bytes,
    {
        data
    }

    fn as_bytes<'bytes, 'source: 'bytes>(value: &'bytes &'source [u8]) -> &'bytes [u8] {
        value
    }

    fn type_name() -> redb::TypeName {
        redb::TypeName::new("shukuzo::state::flat::Row")
    }
}

/// Layout 1's main trie rows by key.
pub(crate) const STATE: TableDefinition<'_, &'static [u8], Old> = TableDefinition::new("state");

/// Layout 1's child trie rows by prefixed child storage key and key.
pub(crate) const CHILDREN: TableDefinition<'_, (&'static [u8], &'static [u8]), Old> =
    TableDefinition::new("children");

/// Upgrades the state database `db` of layout 1 or 2 in one flushed transaction: rewrites a
/// layout 1 database's flat rows into the current tables and removes the old ones, removes the
/// branch nodes and records the layout. An upgrade stopped before its commit leaves the earlier
/// layout whole, and the next open repeats it. Each rewritten row is checked as it is read, which
/// admits it.
pub(crate) fn upgrade(
    db: &redb::Database,
    writes: &crate::metrics::Writes,
) -> Result<(), StoreError> {
    crate::sync::commit(upgraded(db)?, writes)
}

/// The uncommitted transaction holding `db`'s upgrade.
pub(crate) fn upgraded(db: &redb::Database) -> Result<redb::WriteTransaction, StoreError> {
    let write = db.begin_write()?;
    if view::layout_in(&write)? == Some(FROM) {
        {
            let mut tables = Tables::open(&write)?;
            rows(&write.open_table(STATE)?, &mut tables.main)?;
            rows(&write.open_table(CHILDREN)?, &mut tables.children)?;
        }
        let _ = write.delete_table(STATE)?;
        let _ = write.delete_table(CHILDREN)?;
    }
    let _ = write.delete_table(BRANCHES)?;
    let _ = write.open_table(view::METADATA)?.insert(view::FLAT_LAYOUT, LAYOUT)?;
    Ok(write)
}

/// Writes each of `old`'s rows, in key order, into `trie`.
fn rows<K: redb::Key + 'static>(
    old: &redb::Table<'_, K, Old>,
    trie: &mut Trie<'_, K>,
) -> Result<(), StoreError> {
    for row in old.iter()? {
        let (key, bytes) = row?;
        let key = key.value();
        match decode(bytes.value())? {
            (Some(value), history) => {
                let _ = super::put(trie, &key, &value, &history)?;
            }
            (None, history) => {
                let _ = trie.graves.insert(&key, history)?;
            }
        }
    }
    Ok(())
}

/// A layout 1 row's value, `None` for a dead key, and its history.
type Decoded<'row> = (Option<StorageBytes<&'row [u8]>>, History<'row>);

/// A layout 1 row's value, `None` for a dead key, and history, checked as layout 1's admission
/// checked it.
fn decode(data: &[u8]) -> Result<Decoded<'_>, StoreError> {
    let Some((&flags, rest)) = data.split_first() else { return Err(StoreError::MalformedRecord) };
    let Ok((history, value)) = History::decode::<true>(rest) else {
        return Err(StoreError::MalformedRecord);
    };
    match flags {
        PRESENT => Ok((Some(StorageBytes { hashed: false, bytes: value }), history)),
        PRESENT_HASHED => Ok((Some(StorageBytes { hashed: true, bytes: value }), history)),
        0 if value.is_empty() => Ok((None, history)),
        _ => Err(StoreError::MalformedRecord),
    }
}
