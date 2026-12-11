use core::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use redb::{
    ReadableDatabase as _, ReadableTable as _, ReadableTableMetadata as _, TableDefinition,
};
use sp_core::H256;

use crate::error::VersionedArtifact;
use crate::store::{FileBackend, Roots};
use crate::{Store, StoreError};

/// The sends of one identical request a peer accepts; the SDK's
/// `MAX_NUMBER_OF_SAME_REQUESTS_PER_PEER` bans the peer at the third repeat.
pub const MAX_SAME_REQUESTS: u8 = 2;

/// The most live duplicate identities the store's request ledger keeps. Every row belongs to
/// one SDK protocol, peer and request identity; retries of the same tuple reuse its row.
/// The cap applies across all protocols and across restarts.
const MAX_LIVE_REQUEST_IDENTITIES: u64 = 1 << 20;

/// A request's key: its protocol, its peer, then its identity. Stored in the layout of the tuple
/// of its fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequestKey<'key> {
    /// [`BLOCK`], [`WARP`] or the hash of the block whose state is requested.
    protocol: &'key [u8],
    peer: &'key [u8],
    request: &'key [u8],
}

impl redb::Value for RequestKey<'_> {
    type SelfType<'key>
        = RequestKey<'key>
    where
        Self: 'key;
    type AsBytes<'request>
        = Vec<u8>
    where
        Self: 'request;

    fn fixed_width() -> Option<usize> {
        <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::fixed_width()
    }

    fn from_bytes<'key>(data: &'key [u8]) -> RequestKey<'key>
    where
        Self: 'key,
    {
        let (protocol, peer, request) =
            <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::from_bytes(data);
        RequestKey { protocol, peer, request }
    }

    fn as_bytes<'value, 'key: 'value>(value: &'value RequestKey<'key>) -> Vec<u8>
    where
        Self: 'key,
    {
        let stored = (value.protocol, value.peer, value.request);
        <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::as_bytes(&stored)
    }

    fn type_name() -> redb::TypeName {
        <(&'static [u8], &'static [u8], &'static [u8]) as redb::Value>::type_name()
    }
}

impl redb::Key for RequestKey<'_> {
    fn compare(data1: &[u8], data2: &[u8]) -> core::cmp::Ordering {
        <(&'static [u8], &'static [u8], &'static [u8]) as redb::Key>::compare(data1, data2)
    }
}

pub(crate) const FILE: &str = "requests.redb";

/// The protocol identities and the reservation rows change versions together.
const VERSION: u32 = 1;
const VERSIONS: TableDefinition<'_, (), u32> = TableDefinition::new("version");

const REQUESTS: TableDefinition<'static, RequestKey<'static>, (u32, u8)> =
    TableDefinition::new("state_requests");
// reason: a one-byte protocol cannot be a state request's block hash.
const BLOCK: &[u8] = &[0];
const WARP: &[u8] = &[1];

/// Whether an existing ledger's regular file and persisted format can be opened.
pub(crate) fn check_existing(
    builder: &redb::Builder,
    path: &Path,
    roots: Roots,
) -> Result<bool, StoreError> {
    let Some(metadata) = super::regular_metadata(path)? else { return Ok(false) };
    if metadata.len() == 0 {
        return Err(StoreError::DatabaseEmpty);
    }
    let (db, _) = builder.open_read_only_with_recovery(path, roots == Roots::Verified)?;
    let read = db.begin_read()?;
    let found = match read.open_table(VERSIONS) {
        Ok(table) => table.get(())?.map(|row| row.value()),
        Err(redb::TableError::TableDoesNotExist(_)) => None,
        Err(error) => return Err(StoreError::from(error)),
    };
    if found != Some(VERSION) {
        return Err(StoreError::UnsupportedArtifactVersion {
            artifact: VersionedArtifact::RequestLedger,
            found,
            expected: VERSION,
        });
    }
    let _ = read.open_table(REQUESTS)?;
    Ok(true)
}

/// Counts reserved sends across reconnects and restarts, outside every removable scratch directory.
pub struct Requests {
    db: redb::Database,
    _store: Arc<Store>,
    writes: crate::metrics::Writes,
}

impl fmt::Debug for Requests {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Requests").finish_non_exhaustive()
    }
}

impl Requests {
    /// Opens the request counts in the store's `executions` directory with `cache` bytes of cache.
    pub fn open(store: Arc<Store>, cache: usize) -> Result<Self, StoreError> {
        let directory = store.core().directory.join(super::DIRECTORY);
        if !super::real_directory(&directory)? {
            fs::create_dir_all(&directory).map_err(crate::error::access(&directory))?;
        }
        let path = directory.join(FILE);
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(cache);
        let writes = store.core().writes.database("state_requests");
        let db = if check_existing(&builder, &path, Roots::Opening)? {
            let Some((file, _)) = crate::store::regular(&path, rustix::fs::OFlags::RDWR)? else {
                return Err(StoreError::MistypedEntry { name: crate::store::named(&path) });
            };
            builder.create_with_backend(FileBackend { file, path, writes: writes.clone() })?
        } else {
            let pending = store.pending()?;
            let temporary = tempfile::NamedTempFile::new_in(pending.path())
                .map_err(crate::error::access(pending.path()))?;
            let db = builder.create_with_backend(FileBackend {
                file: temporary
                    .as_file()
                    .try_clone()
                    .map_err(crate::error::access(temporary.path()))?,
                path: path.clone(),
                writes: writes.clone(),
            })?;
            let write = db.begin_write()?;
            let _ = write.open_table(VERSIONS)?.insert((), VERSION)?;
            let _ = write.open_table(REQUESTS)?;
            crate::sync::commit(write, &writes)?;
            fs::rename(temporary.path(), &path).map_err(crate::error::access(&path))?;
            crate::sync::directory(writes.effects, &directory);
            db
        };
        Ok(Self { db, _store: store, writes })
    }

    #[cfg(any(test, feature = "testing"))]
    /// The sends reserved for one peer's request of `block` from `start`.
    pub fn count(&self, peer: &[u8], block: &[u8], start: &[Vec<u8>]) -> Result<u8, StoreError> {
        let cursor = start.encode();
        let read = self.db.begin_read()?;
        let rows = read.open_table(REQUESTS)?;
        match rows.get(RequestKey { protocol: block, peer, request: cursor.as_slice() })? {
            Some(row) => {
                let (_, count) = row.value();
                if count > MAX_SAME_REQUESTS {
                    return Err(StoreError::RecordMismatch);
                }
                Ok(count)
            }
            None => Ok(0),
        }
    }

    /// The flushed reservation precedes the network send; cancellation spends it.
    pub fn reserve(
        &self,
        peer: &[u8],
        number: u32,
        block: &[u8],
        start: &[Vec<u8>],
    ) -> Result<bool, StoreError> {
        let cursor = start.encode();
        self.reserve_key(&RequestKey { protocol: block, peer, request: &cursor }, number)
    }

    /// Reserves a block request before transmission, including body and justification downloads.
    /// `request` encodes the SDK duplicate identity: starting block, effective maximum,
    /// direction, attributes and multiple-justification support, without a local request id.
    pub fn reserve_block(
        &self,
        peer: &[u8],
        number: u32,
        request: &[u8],
    ) -> Result<bool, StoreError> {
        self.reserve_key(&RequestKey { protocol: BLOCK, peer, request }, number)
    }

    /// Reserves a warp proof request from `begin` before transmission.
    pub fn reserve_warp(&self, peer: &[u8], number: u32, begin: &H256) -> Result<bool, StoreError> {
        self.reserve_key(&RequestKey { protocol: WARP, peer, request: begin.as_bytes() }, number)
    }

    fn reserve_key(&self, key: &RequestKey<'_>, number: u32) -> Result<bool, StoreError> {
        self.reserve_with_capacity(key, number, MAX_LIVE_REQUEST_IDENTITIES)
    }

    fn reserve_with_capacity(
        &self,
        key: &RequestKey<'_>,
        number: u32,
        capacity: u64,
    ) -> Result<bool, StoreError> {
        let write = self.db.begin_write()?;
        {
            let mut rows = write.open_table(REQUESTS)?;
            let count = match rows.get(key)? {
                Some(row) => row.value().1,
                None => {
                    if rows.len()? >= capacity {
                        return Ok(false);
                    }
                    0
                }
            };
            if count > MAX_SAME_REQUESTS {
                return Err(StoreError::RecordMismatch);
            }
            if count == MAX_SAME_REQUESTS {
                return Ok(false);
            }
            let _ = rows.insert(key, (number, count + 1))?;
        }
        crate::sync::commit(write, &self.writes)?;
        Ok(true)
    }

    /// Forgets a block request for every peer after flushed progress makes it unreachable on restart.
    /// `request` is the same SDK duplicate identity supplied to `reserve_block`.
    pub fn retire_block(&self, request: &[u8]) -> Result<(), StoreError> {
        self.retire(BLOCK, Some(request))
    }

    /// Retires block identities their owner proves unreachable after durable progress. Every
    /// matching count leaves in one flushed transaction; a failed check aborts all removals.
    /// State and warp identities are not considered.
    pub fn retire_blocks<F: FnMut(&[u8]) -> Result<bool, StoreError>>(
        &self,
        mut unreachable: F,
    ) -> Result<(), StoreError> {
        let write = self.db.begin_write()?;
        let mut removed = false;
        let mut failed = None;
        {
            let mut rows = write.open_table(REQUESTS)?;
            // BLOCK is [0]; [0, 0] is its exclusive successor among protocol byte strings.
            // Stream its rows without retaining an allocation for every historical identity.
            let start = RequestKey { protocol: BLOCK, peer: &[], request: &[] };
            let end = RequestKey { protocol: &[0, 0], peer: &[], request: &[] };
            for row in rows.extract_from_if(start..end, |key, _| {
                if failed.is_some() {
                    return false;
                }
                match unreachable(key.request) {
                    Ok(unreachable) => unreachable,
                    Err(error) => {
                        failed = Some(error);
                        false
                    }
                }
            })? {
                let _ = row?;
                removed = true;
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        if !removed {
            return Ok(());
        }
        crate::sync::commit(write, &self.writes)
    }

    /// Forgets a warp proof request after flushed target import makes it unreachable on restart.
    pub fn retire_warp(&self, begin: &H256) -> Result<(), StoreError> {
        self.retire(WARP, Some(begin.as_bytes()))
    }

    /// Forgets every cursor after the received state's durable seed or import can recover it.
    pub fn retire_state(&self, block: &H256) -> Result<(), StoreError> {
        self.retire(block.as_bytes(), None)
    }

    fn retire(&self, protocol: &[u8], request: Option<&[u8]>) -> Result<(), StoreError> {
        let write = self.db.begin_write()?;
        let mut removed = false;
        {
            let mut rows = write.open_table(REQUESTS)?;
            for row in rows.extract_if(|key, _| {
                key.protocol == protocol && request.is_none_or(|request| key.request == request)
            })? {
                let _ = row?;
                removed = true;
            }
        }
        if !removed {
            return Ok(());
        }
        crate::sync::commit(write, &self.writes)
    }

    /// A state boundary strictly below the kept floor or joined prefix cannot be requested again.
    /// Keep the prefix boundary itself: losing its scratch may require receiving that state.
    /// Block and warp request retirement follows their own flushed progress.
    pub fn prune_before(&self, number: u32) -> Result<(), StoreError> {
        let write = self.db.begin_write()?;
        let mut removed = false;
        {
            let mut counts = write.open_table(REQUESTS)?;
            for row in counts.extract_if(|key, (at, _)| {
                key.protocol != BLOCK && key.protocol != WARP && at < number
            })? {
                let _ = row?;
                removed = true;
            }
        }
        if !removed {
            return Ok(());
        }
        crate::sync::commit(write, &self.writes)
    }
}

#[cfg(test)]
mod tests;
