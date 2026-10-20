//! Test-only access to store snapshots, readers and fixtures.

pub use crate::store::testing::{
    KeptFile, Reader, RecordEntry, Snapshot, SnapshotRecords, archive_history_complete,
    before_close, close_gap_blocks, fail_state_iteration, finality_validated, record_ancestry,
};

/// The caller-drawn values of every store a test creates.
pub const RANDOMNESS: crate::Randomness = crate::Randomness { identity: [1; 32] };

/// The caller-drawn values of a second, independent store beside one opened with [`RANDOMNESS`].
pub const OTHER_RANDOMNESS: crate::Randomness = crate::Randomness { identity: [2; 32] };

/// Waits for the store to end and reports the cause to the test.
pub async fn failed(store: &crate::Store) -> String {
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
