//! The state database: `state.redb`, holding the flat state and the live counts after
//! the last applied file range, and the row naming that range's last block. It changes once per
//! range, at the close, and at the state import and pruning, so the per-block commits of
//! the chain database never pay for it.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use redb::{Database, ReadOnlyTable, ReadTransaction, ReadableDatabase as _, TableDefinition};

use crate::StoreError;

/// The last block of the last range applied to the flat rows and branch rows, or of the imported
/// state before the first close.
pub(crate) const APPLIED: TableDefinition<'_, (), (u32, [u8; 32])> =
    TableDefinition::new("applied");

/// The state database's file name in the store directory.
pub(crate) const FILE: &str = "state.redb";

/// A trie kind's head rows.
pub(crate) type HeadTable<K> = ReadOnlyTable<K, crate::state::flat::Row<'static>>;

/// A trie kind's long values.
pub(crate) type ValueTable<K> = ReadOnlyTable<K, &'static [u8]>;

/// A trie kind's graves.
pub(crate) type GraveTable<K> = ReadOnlyTable<K, crate::state::flat::History<'static>>;

/// A child trie table keyed by the prefixed child key and the row's key.
type ChildTable<V> = ReadOnlyTable<(&'static [u8], &'static [u8]), V>;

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
    pub head: OnceLock<HeadTable<&'static [u8]>>,
    pub values: OnceLock<ValueTable<&'static [u8]>>,
    pub graves: OnceLock<GraveTable<&'static [u8]>>,
    pub child_head: OnceLock<ChildTable<crate::state::flat::Row<'static>>>,
    pub child_values: OnceLock<ChildTable<&'static [u8]>>,
    pub child_graves: OnceLock<ChildTable<crate::state::flat::History<'static>>>,
    /// After `read` and its tables: redb's database drop closes the memory they use.
    #[expect(dead_code, reason = "keeps the database open until the read and its tables drop")]
    pub database: Arc<crate::store::Db>,
}

impl View {
    /// The current snapshot of `db` with the applied block it records: an open's, a state
    /// import's, or the one a range's close takes before its record publishes it.
    pub(crate) fn try_new(db: &Arc<crate::store::Db>) -> Result<Self, StoreError> {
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
    pub(crate) fn again(&self, db: &Arc<crate::store::Db>) -> Result<Self, StoreError> {
        Ok(Self::at(db.begin_read()?, self.applied, db))
    }

    pub(crate) fn head(&self) -> Result<&HeadTable<&'static [u8]>, StoreError> {
        crate::store::opened(&self.head, || {
            Ok(self.read.open_table(crate::state::flat::MAIN.head)?)
        })
    }

    pub(crate) fn values(&self) -> Result<&ValueTable<&'static [u8]>, StoreError> {
        crate::store::opened(&self.values, || {
            Ok(self.read.open_table(crate::state::flat::MAIN.values)?)
        })
    }

    pub(crate) fn graves(&self) -> Result<&GraveTable<&'static [u8]>, StoreError> {
        crate::store::opened(&self.graves, || {
            Ok(self.read.open_table(crate::state::flat::MAIN.graves)?)
        })
    }

    pub(crate) fn child_head(
        &self,
    ) -> Result<&ChildTable<crate::state::flat::Row<'static>>, StoreError> {
        crate::store::opened(&self.child_head, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.head)?)
        })
    }

    pub(crate) fn child_values(&self) -> Result<&ChildTable<&'static [u8]>, StoreError> {
        crate::store::opened(&self.child_values, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.values)?)
        })
    }

    pub(crate) fn child_graves(
        &self,
    ) -> Result<&ChildTable<crate::state::flat::History<'static>>, StoreError> {
        crate::store::opened(&self.child_graves, || {
            Ok(self.read.open_table(crate::state::flat::CHILDREN.graves)?)
        })
    }

    #[expect(
        clippy::disallowed_types,
        reason = "each table opens on the first read that needs it and stays open for the view's life"
    )]
    fn at(read: ReadTransaction, applied: u32, db: &Arc<crate::store::Db>) -> Self {
        Self {
            applied,
            read,
            head: OnceLock::new(),
            values: OnceLock::new(),
            graves: OnceLock::new(),
            child_head: OnceLock::new(),
            child_values: OnceLock::new(),
            child_graves: OnceLock::new(),
            database: Arc::clone(db),
        }
    }
}

/// Opens the state database of the existing store in `directory`. A store is named only after
/// its state database (`create`), so a store without one lost it, and opening refuses it: its
/// flat state is the state every read below the key indexes answers from.
pub(crate) fn open(
    directory: &Path,
    builder: &redb::Builder,
    writes: &crate::metrics::Writes,
) -> Result<Database, StoreError> {
    match crate::store::existing(directory.join(FILE), builder, writes.database("state")) {
        Err(StoreError::AccessPath { path: _, source })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            Err(StoreError::MissingStore { path: PathBuf::from(directory) })
        }
        opened => opened,
    }
}

/// Creates the empty state database of a store being created in `directory`, synchronized
/// before it is named and before the chain database is, which names the store: a state database
/// beside no chain database is an interrupted creation's, which the next creating open finishes
/// by naming its staged chain database.
pub(crate) fn create(
    directory: &Path,
    builder: &redb::Builder,
    identity: &[u8; crate::store::STORE_ID_BYTES],
    writes: &crate::metrics::Writes,
) -> Result<Database, StoreError> {
    let path = directory.join(FILE);
    let writes = writes.database("state");
    let creating = directory.join("pending").join(FILE);
    let db = crate::store::created(&creating, path.clone(), builder, writes.clone())?;
    let write = db.begin_write()?;
    crate::store::create_state_tables(&write)?;
    let _ = write.open_table(crate::store::VERSION)?.insert((), crate::format::STATE)?;
    let _ = write.open_table(crate::store::STORE_ID)?.insert((), *identity)?;
    crate::sync::commit(write, &writes)?;
    fs::rename(&creating, &path).map_err(crate::error::access(&path))?;
    crate::sync::directory(writes.effects, directory);
    writes.directory_syncs.inc();
    Ok(db)
}
