use core::fmt;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::Encode as _;
use parking_lot::Mutex;
use redb::{ReadableDatabase as _, ReadableTable as _, TableDefinition};

use crate::error::VersionedArtifact;
use crate::store::FileBackend;
use crate::store::admission::Roots;
use crate::{Store, StoreError};

/// The most live duplicate block identities the store's request ledger keeps. Every row belongs to
/// one SDK protocol, peer and request identity; retries of the same tuple reuse its row.
/// A block request that needs another row is refused at the cap, across restarts, until finality
/// retires some; a state request never is, and its row stays.
const MAX_LIVE_REQUEST_IDENTITIES: u64 = 1 << 20;

/// A request's key: its protocol, its peer, then its identity. Stored in the layout of the tuple
/// of its fields in order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RequestKey<'key> {
    /// [`BLOCK`] or the hash of the block whose state is requested.
    protocol: &'key [u8],
    peer: &'key [u8],
    request: &'key [u8],
}

crate::block::tuple_values!(
    RequestKey<'static> as RequestKey<'key>: (&'static [u8], &'static [u8], &'static [u8]) =>
        'key, RequestKey(protocol, peer, request);
);

impl redb::Key for RequestKey<'static> {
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

/// Whether an existing ledger's regular file and persisted format can be opened.
pub(crate) fn check_existing(
    builder: &redb::Builder,
    path: &Path,
    roots: Roots,
) -> Result<bool, StoreError> {
    let Some(metadata) = crate::execution::regular_metadata(path)? else { return Ok(false) };
    if metadata.len() == 0 {
        return Err(StoreError::DatabaseEmpty);
    }
    let db = builder.open_read_only_with_recovery(path, roots == Roots::Verified)?;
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
    block_identities: Mutex<u64>,
    #[expect(
        dead_code,
        reason = "keeps the store and its directory lock alive while the ledger is open"
    )]
    store: Arc<Store>,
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
        let directory = store.core().shared.directory.join(crate::execution::DIRECTORY);
        if !crate::execution::real_directory(&directory)? {
            fs::create_dir_all(&directory).map_err(crate::error::access(&directory))?;
        }
        let path = directory.join(FILE);
        let mut builder = redb::Database::builder();
        let _ = builder.set_cache_size(cache);
        let writes = store.core().writes.database("state_requests");
        let (db, block_identities) = if check_existing(&builder, &path, Roots::Opening)? {
            let Some((file, _)) = crate::store::regular(&path, rustix::fs::OFlags::RDWR)? else {
                return Err(StoreError::MistypedEntry { name: crate::store::named(&path) });
            };
            let db =
                builder.create_with_backend(FileBackend { file, path, writes: writes.clone() })?;
            let blocks = count_block_identities(&db)?;
            (db, blocks)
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
            (db, 0)
        };
        Ok(Self { db, block_identities: Mutex::new(block_identities), store, writes })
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
                if count > crate::execution::MAX_SAME_REQUESTS {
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
        let key = RequestKey { protocol: block, peer, request: &cursor };
        self.reserve_key(&key, number, None)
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
        let key = RequestKey { protocol: BLOCK, peer, request };
        self.reserve_key(&key, number, Some(MAX_LIVE_REQUEST_IDENTITIES))
    }

    /// Retires block identities their owner proves unreachable after durable progress, handing
    /// each row's request key and recorded block number to `unreachable`. Every matching count
    /// leaves in one flushed transaction; a failed check aborts all removals. State identities are
    /// not considered.
    pub fn retire_blocks<F: FnMut(&[u8], u32) -> Result<bool, StoreError>>(
        &self,
        mut unreachable: F,
    ) -> Result<(), StoreError> {
        let mut blocks = self.block_identities.lock();
        let write = self.db.begin_write()?;
        let mut removed: u64 = 0;
        let mut failed = None;
        {
            let mut rows = write.open_table(REQUESTS)?;
            // BLOCK is [0]; [0, 0] is its exclusive successor among protocol byte strings.
            // Stream its rows without retaining an allocation for every historical identity.
            let (start, end) = block_bounds();
            for row in rows.extract_from_if(start..end, |key, (number, _)| {
                if failed.is_some() {
                    return false;
                }
                match unreachable(key.request, number) {
                    Ok(unreachable) => unreachable,
                    Err(error) => {
                        failed = Some(error);
                        false
                    }
                }
            })? {
                let _ = row?;
                removed += 1;
            }
        }
        if let Some(error) = failed {
            return Err(error);
        }
        if removed == 0 {
            return Ok(());
        }
        crate::sync::commit(write, &self.writes)?;
        *blocks = blocks.saturating_sub(removed);
        Ok(())
    }

    fn reserve_key(
        &self,
        key: &RequestKey<'_>,
        number: u32,
        block_capacity: Option<u64>,
    ) -> Result<bool, StoreError> {
        let mut blocks = block_capacity.map(|capacity| (self.block_identities.lock(), capacity));
        let write = self.db.begin_write()?;
        let mut inserted = false;
        {
            let mut rows = write.open_table(REQUESTS)?;
            let count = match rows.get(key)? {
                Some(row) => row.value().1,
                None => {
                    if blocks.as_ref().is_some_and(|(count, capacity)| **count >= *capacity) {
                        return Ok(false);
                    }
                    inserted = true;
                    0
                }
            };
            if count > crate::execution::MAX_SAME_REQUESTS {
                return Err(StoreError::RecordMismatch);
            }
            if count == crate::execution::MAX_SAME_REQUESTS {
                return Ok(false);
            }
            let _ = rows.insert(key, (number, count + 1))?;
        }
        crate::sync::commit(write, &self.writes)?;
        if inserted && let Some((count, _)) = &mut blocks {
            **count += 1;
        }
        Ok(true)
    }
}

fn count_block_identities(db: &redb::Database) -> Result<u64, StoreError> {
    let read = db.begin_read()?;
    let rows = read.open_table(REQUESTS)?;
    let (start, end) = block_bounds();
    let mut blocks: u64 = 0;
    for row in rows.range(start..end)? {
        let _ = row?;
        blocks += 1;
    }
    Ok(blocks)
}

fn block_bounds() -> (RequestKey<'static>, RequestKey<'static>) {
    (
        RequestKey { protocol: BLOCK, peer: &[], request: &[] },
        RequestKey { protocol: &[0, 0], peer: &[], request: &[] },
    )
}

#[cfg(test)]
mod tests;
