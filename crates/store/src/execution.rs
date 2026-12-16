//! State reception and the durable request ledger.
#![expect(
    clippy::pub_use,
    reason = "the node names the state reception and request types at `execution::`"
)]

mod pool;
mod requests;
mod trie;

use std::fs;
use std::path::Path;
use std::sync::Arc;

use crate::StoreError;
pub use crate::execution::pool::{Completed, Pool, PoolIter, Response};
pub use crate::execution::requests::Requests;

/// The sends of one identical request a peer accepts; the SDK's
/// `MAX_NUMBER_OF_SAME_REQUESTS_PER_PEER` bans the peer at the third repeat.
pub const MAX_SAME_REQUESTS: u8 = 2;

const DIRECTORY: &str = "executions";

/// Admit the request ledger without opening it for writing.
pub(crate) fn admit_directory(
    directory: &Path,
    roots: crate::store::admission::Roots,
) -> Result<(), StoreError> {
    let mut builder = redb::Builder::new();
    let _ = builder.set_cache_size(1 << 20);
    let ledger = directory.join(DIRECTORY).join(requests::FILE);
    let _ = requests::check_existing(&builder, &ledger, roots)
        .map_err(|cause| StoreError::ExecutionEntry { path: ledger, cause: Arc::new(cause) })?;
    Ok(())
}

fn metadata(path: &Path) -> Result<Option<fs::Metadata>, StoreError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(crate::error::access(path)(error)),
    }
}

fn real_directory(path: &Path) -> Result<bool, StoreError> {
    match metadata(path)? {
        Some(metadata) if metadata.is_dir() => Ok(true),
        Some(_) => Err(StoreError::MistypedEntry { name: crate::store::named(path) }),
        None => Ok(false),
    }
}

fn regular_metadata(path: &Path) -> Result<Option<fs::Metadata>, StoreError> {
    match metadata(path)? {
        Some(metadata) if !metadata.is_file() => {
            Err(StoreError::MistypedEntry { name: crate::store::named(path) })
        }
        found => Ok(found),
    }
}
