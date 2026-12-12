//! The state database: `state.redb`, holding the flat state and the live counts after
//! the last applied file range, and the row naming that range's last block. It changes once per
//! range, at the close, and at the state import and pruning, so the per-block commits of
//! the chain database never pay for it.

use crate::StoreError;
use crate::state::flat::upgrade;
use redb::{
    Database, ReadOnlyTable, ReadTransaction, ReadableDatabase as _, ReadableTable as _,
    TableDefinition,
};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

/// The last block of the last range applied to the flat rows and branch rows, or of the imported
/// state before the first close.
pub(crate) const APPLIED: TableDefinition<'_, (), (u32, [u8; 32])> =
    TableDefinition::new("applied");

/// Format versions of the state database and its flat rows.
pub(crate) const METADATA: TableDefinition<'_, u8, u32> = TableDefinition::new("state_metadata");

/// The version key for the flat-row encoding.
pub(crate) const FLAT_LAYOUT: u8 = 1;

/// The state database's file name in the store directory.
pub(crate) const FILE: &str = "state.redb";

/// A trie kind's head rows.
pub(crate) type HeadTable<K> = ReadOnlyTable<K, crate::state::flat::Row<'static>>;

/// A trie kind's long values.
pub(crate) type ValueTable<K> = ReadOnlyTable<K, &'static [u8]>;

/// A trie kind's graves.
pub(crate) type GraveTable<K> = ReadOnlyTable<K, crate::state::flat::History<'static>>;

/// One snapshot of the state database with the tables reads open from it, each by the first read
/// that needs it. Every publication between two closes shares one: within a publication the flat
/// rows are exactly the state after `applied`, and every range after it has its key index and its
/// node index.
#[expect(
    clippy::disallowed_types,
    reason = "each table opens on the first read that needs it and stays open for the view's life"
)]
pub(crate) struct View {
    pub applied: u32,
    pub read: ReadTransaction,
    pub head: OnceLock<HeadTable<crate::state::flat::MainKey>>,
    pub values: OnceLock<ValueTable<crate::state::flat::MainKey>>,
    pub graves: OnceLock<GraveTable<crate::state::flat::MainKey>>,
    pub child_head: OnceLock<HeadTable<crate::state::flat::ChildKey>>,
    pub child_values: OnceLock<ValueTable<crate::state::flat::ChildKey>>,
    pub child_graves: OnceLock<GraveTable<crate::state::flat::ChildKey>>,
    /// After `read` and its tables: redb's database drop closes the memory they use.
    pub _db: Arc<super::Db>,
}

impl View {
    /// The current snapshot of `db` with the applied block it records: an open's, a state
    /// import's, or the one a range's close takes before its record publishes it.
    pub(crate) fn new(db: &Arc<super::Db>) -> Result<Self, StoreError> {
        let read = db.begin_read()?;
        #[expect(
            clippy::disallowed_methods,
            reason = "a state database without state has applied nothing, as an empty store's DRAINED"
        )]
        let applied = read.open_table(APPLIED)?.get(())?.map_or(0, |row| row.value().0);
        Ok(Self::at(read, applied, db))
    }

    /// The current snapshot of `db` with this view's applied block. A join and a pruning pass's
    /// forget apply no range, so they publish the range the installed view names:
    /// a range whose close applied it and then failed before its record stays open, with its key
    /// index, until that close records it.
    pub(crate) fn again(&self, db: &Arc<super::Db>) -> Result<Self, StoreError> {
        Ok(Self::at(db.begin_read()?, self.applied, db))
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each table opens on the first read that needs it and stays open for the view's life"
    )]
    fn at(read: ReadTransaction, applied: u32, db: &Arc<super::Db>) -> Self {
        Self {
            applied,
            read,
            head: OnceLock::new(),
            values: OnceLock::new(),
            graves: OnceLock::new(),
            child_head: OnceLock::new(),
            child_values: OnceLock::new(),
            child_graves: OnceLock::new(),
            _db: Arc::clone(db),
        }
    }

    pub(crate) fn head(&self) -> Result<&HeadTable<crate::state::flat::MainKey>, StoreError> {
        super::opened(&self.head, || Ok(self.read.open_table(crate::state::flat::MAIN.head)?))
    }

    pub(crate) fn values(&self) -> Result<&ValueTable<crate::state::flat::MainKey>, StoreError> {
        super::opened(&self.values, || Ok(self.read.open_table(crate::state::flat::MAIN.values)?))
    }

    pub(crate) fn graves(&self) -> Result<&GraveTable<crate::state::flat::MainKey>, StoreError> {
        super::opened(&self.graves, || Ok(self.read.open_table(crate::state::flat::MAIN.graves)?))
    }

    pub(crate) fn child_head(
        &self,
    ) -> Result<&HeadTable<crate::state::flat::ChildKey>, StoreError> {
        super::opened(&self.child_head, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.head)?)
        })
    }

    pub(crate) fn child_values(
        &self,
    ) -> Result<&ValueTable<crate::state::flat::ChildKey>, StoreError> {
        super::opened(&self.child_values, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.values)?)
        })
    }

    pub(crate) fn child_graves(
        &self,
    ) -> Result<&GraveTable<crate::state::flat::ChildKey>, StoreError> {
        super::opened(&self.child_graves, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.graves)?)
        })
    }
}

/// Opens the state database of the existing store in `directory`. A store is named only after
/// its state database (`create`), so a store without one lost it, and opening refuses it: its
/// flat state is the state every read below the key indexes answers from. A flat state of the
/// layout before this one is upgraded first.
pub(crate) fn open(
    directory: &Path,
    builder: &redb::Builder,
    writes: &crate::metrics::Writes,
) -> Result<Database, StoreError> {
    let writes = writes.database("state");
    let db = match super::existing(directory.join(FILE), builder, writes.clone()) {
        Err(StoreError::AccessPath { path: _, source })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            return Err(StoreError::MissingStore { path: PathBuf::from(directory) });
        }
        opened => opened?,
    };
    if let Some(from @ (upgrade::FROM | upgrade::BRANCHED)) = layout(&db.begin_read()?)? {
        crate::format::upgrading("state database flat layout", from, crate::state::flat::LAYOUT);
        upgrade::upgrade(&db, &writes)?;
    }
    Ok(db)
}

/// The flat layout the state database read by `read` records.
pub(crate) fn layout(read: &ReadTransaction) -> Result<Option<u32>, StoreError> {
    Ok(read.open_table(METADATA)?.get(FLAT_LAYOUT)?.map(|row| row.value()))
}

/// The flat layout the state database written by `write` records.
pub(crate) fn layout_in(write: &redb::WriteTransaction) -> Result<Option<u32>, StoreError> {
    Ok(write.open_table(METADATA)?.get(FLAT_LAYOUT)?.map(|row| row.value()))
}

/// Creates the empty state database of a store being created in `directory`, synchronized
/// before it is named and before the chain database is, which names the store: a state database
/// beside no chain database is an interrupted creation's, which the next creating open finishes
/// by naming its staged chain database.
pub(crate) fn create(
    directory: &Path,
    builder: &redb::Builder,
    identity: &[u8; super::STORE_ID_BYTES],
    writes: &crate::metrics::Writes,
) -> Result<Database, StoreError> {
    let path = directory.join(FILE);
    let writes = writes.database("state");
    let creating = directory.join("pending").join(FILE);
    let db = super::created(&creating, path.clone(), builder, writes.clone())?;
    let write = db.begin_write()?;
    super::create_state_tables(&write)?;
    let mut metadata = write.open_table(METADATA)?;
    let _ = metadata.insert(0, crate::format::STATE)?;
    let _ = metadata.insert(FLAT_LAYOUT, crate::state::flat::LAYOUT)?;
    drop(metadata);
    let _ = write.open_table(super::STORE_ID)?.insert((), *identity)?;
    crate::sync::commit(write, &writes)?;
    fs::rename(&creating, &path).map_err(crate::error::access(&path))?;
    crate::sync::directory(writes.effects, directory);
    writes.directory_syncs.inc();
    Ok(db)
}
