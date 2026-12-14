use std::sync::Arc;

use parking_lot::Mutex;
use sp_consensus_babe::Slot;
use sp_core::H256;
use sp_runtime::traits::BlakeTwo256;
use sp_state_machine::OverlayedChanges;

pub(crate) type Changes = OverlayedChanges<BlakeTwo256>;

#[derive(PartialEq, Eq)]
pub(crate) struct PendingKey {
    pub parent: H256,
    pub revision: u64,
    pub slot: Slot,
}

struct Published {
    key: PendingKey,
    changes: Arc<Mutex<Option<Changes>>>,
}

/// Keep one reusable prefix. Requests already using an older publication can finish with it.
#[derive(Default)]
pub(crate) struct Prefix {
    published: Mutex<Option<Published>>,
}

impl Prefix {
    pub(crate) fn publication(&self, key: PendingKey) -> Option<Arc<Mutex<Option<Changes>>>> {
        let mut published = self.published.lock();
        if let Some(current) = &*published {
            if current.key == key {
                return Some(Arc::clone(&current.changes));
            }
            let same_parent_view =
                current.key.parent == key.parent && current.key.revision == key.revision;
            if current.key.revision > key.revision
                || (same_parent_view && current.key.slot > key.slot)
            {
                return None;
            }
        }
        let changes = Arc::new(Mutex::new(None));
        *published = Some(Published { key, changes: Arc::clone(&changes) });
        Some(changes)
    }
}
