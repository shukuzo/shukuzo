use std::sync::Arc;

use parking_lot::Mutex;
use sp_consensus_babe::Slot;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::OverlayedChanges;

type Kept = Option<(Slot, OverlayedChanges<BlakeTwo256>)>;
pub(crate) type PendingPrefix = tokio::sync::OwnedMutexGuard<Kept>;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct PendingKey {
    pub parent: H256,
    pub revision: u64,
}

struct Published {
    key: PendingKey,
    changes: Arc<tokio::sync::Mutex<Kept>>,
}

/// Keep one reusable prefix. Requests already using an older publication can finish with it.
#[derive(Default)]
pub(crate) struct Prefix {
    published: Mutex<Option<Published>>,
}

impl Prefix {
    pub(crate) fn publication(&self, key: &PendingKey) -> Option<Arc<tokio::sync::Mutex<Kept>>> {
        let mut published = self.published.lock();
        if let Some(current) = &*published {
            if current.key == *key {
                return Some(Arc::clone(&current.changes));
            }
            if current.key.revision > key.revision {
                return None;
            }
        }
        let changes = Arc::new(tokio::sync::Mutex::new(None));
        *published = Some(Published { key: *key, changes: Arc::clone(&changes) });
        Some(changes)
    }
}
