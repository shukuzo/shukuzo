//! Test-only access to store snapshots, readers and fixtures.

use std::path::Path;
use std::sync::Arc;

use parity_scale_codec::{Compact, Encode as _};
use shukuzo_core::block::Header;
use sp_state_machine::{ChildStorageCollection, StorageCollection};
use sp_storage::StateVersion;

use crate::finality::Finalized;
use crate::pruning::Pruning;
use crate::verify::Proven;
use crate::{Row, Store, StoreError};

pub use crate::store::testing::{
    KeptFile, Reader, RecordEntry, Snapshot, SnapshotRecords, archive_history_complete,
    close_gap_blocks, finality_validated, record_ancestry,
};

/// The caller-drawn values of every store a test creates.
pub const RANDOMNESS: crate::Randomness = crate::Randomness { identity: [1; 32] };

/// The caller-drawn values of a second, independent store beside one opened with [`RANDOMNESS`].
pub const OTHER_RANDOMNESS: crate::Randomness = crate::Randomness { identity: [2; 32] };

/// Opens a new store at `path` with the fixed hasher, a 64 MiB cache and [`RANDOMNESS`].
pub fn open(
    path: &Path,
    chain: impl Into<crate::chain::Request>,
    pruning: Option<Pruning>,
    effects: crate::sync::Effects,
) -> Arc<Store> {
    let budgets = crate::Budgets { cache_bytes: 64 << 20 };
    let resources =
        crate::Resources { hasher: crate::SeedableRandomState::fixed(), effects, budgets };
    Store::open(path, chain, Vec::new(), pruning, resources, None, &RANDOMNESS)
        .expect("the test store opens")
}

/// Bootstraps `store` at `finalized` from `rows`, without a body, holding the import lock.
pub fn bootstrap(store: &Store, rows: impl IntoIterator<Item = Row>, finalized: &Finalized) {
    let _import = store.import_lock().write();
    let rows = rows.into_iter().map(Ok);
    let _ = store.bootstrap(rows, finalized, None).expect("the test store bootstraps");
}

/// Commits `header` with `main` and `children` and `body` at state and extrinsics version 1,
/// holding the import lock.
pub fn commit(
    store: &Store,
    header: Header,
    main: StorageCollection,
    children: ChildStorageCollection,
    body: Vec<u8>,
    finalized: &Finalized,
) -> Result<Proven, StoreError> {
    let _import = store.import_lock().write();
    let changes = crate::Unfinalized::new(header, main, children, StateVersion::V1);
    store.commit(crate::Candidate { changes, body, version: StateVersion::V1 }, finalized)
}

/// Commits `finalized`'s header with no changes and an empty body, as [`commit`] does.
pub fn commit_empty(store: &Store, finalized: &Finalized) -> Result<(), StoreError> {
    let (header, body) = (finalized.header().clone(), Compact(0_u32).encode());
    commit(store, header, Vec::new(), Vec::new(), body, finalized).map(drop)
}

/// Waits for the store to end and reports the cause to the test.
pub async fn failed(store: &Store) -> String {
    loop {
        // reason: registered before the end is read, so an end between them wakes it.
        let changed = store.changed();
        match store.ended() {
            Some(crate::End::Failed(error)) => {
                return format!("a task failed: {}", shukuzo_core::error::report(error.as_ref()));
            }
            Some(crate::End::Stopping(cause)) => {
                return format!("the node is stopping: {cause}");
            }
            Some(crate::End::Crossed { set, block }) => {
                return format!("crossed to set {set} at block {block}");
            }
            None => {}
        }
        if let Ok(changed) = changed {
            // reason: a commit or the end wakes it; the end is read next.
            let _woken = changed.await;
        }
    }
}
