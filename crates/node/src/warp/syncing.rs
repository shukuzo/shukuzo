use parking_lot::Mutex;
use tokio::sync::broadcast;

pub(crate) enum Activity {
    Idle,
    Major,
}

impl Activity {
    fn is_major(&self) -> bool {
        matches!(self, Self::Major)
    }
}

/// Major-sync transitions observed by the SDK engine. Registration captures the current value
/// and subscribes inside the same lock as publication, so the first edge cannot be missed.
pub(crate) struct Syncing {
    current: Mutex<Activity>,
    events: broadcast::Sender<bool>,
}

impl Syncing {
    pub(crate) fn new(major: Activity) -> Self {
        Self { current: Mutex::new(major), events: broadcast::Sender::new(CAPACITY) }
    }

    pub(crate) fn subscribe(&self) -> (bool, broadcast::Receiver<bool>) {
        let current = self.current.lock();
        (current.is_major(), self.events.subscribe())
    }

    pub(crate) fn publish(&self, next: Activity) {
        let mut current = self.current.lock();
        let major = next.is_major();
        *current = next;
        drop(self.events.send(major));
    }
}

/// The pinned Frontier subscription buffer holds 16 events.
const CAPACITY: usize = 16;
