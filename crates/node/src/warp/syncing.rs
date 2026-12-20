use core::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use tokio::sync::broadcast;

/// Whether the SDK sync engine is performing major sync.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Major,
    Live,
}

impl Phase {
    const fn is_major(self) -> bool {
        matches!(self, Self::Major)
    }
}

/// Major-sync transitions observed by the SDK engine. Registration captures the current value
/// and subscribes inside the same lock as publication, so the first edge cannot be missed;
/// `is_major` reads the atomic flag without taking the lock.
pub(crate) struct Syncing {
    #[expect(
        clippy::disallowed_types,
        reason = "standalone major-sync flag polled lock-free by SDK components"
    )]
    major: AtomicBool,
    current: Mutex<Phase>,
    events: broadcast::Sender<bool>,
}

impl Syncing {
    #[expect(
        clippy::disallowed_types,
        reason = "standalone major-sync flag polled lock-free by SDK components"
    )]
    pub(crate) fn new(phase: Phase) -> Self {
        Self {
            major: AtomicBool::new(phase.is_major()),
            current: Mutex::new(phase),
            events: broadcast::Sender::new(CAPACITY),
        }
    }

    pub(crate) fn is_major(&self) -> bool {
        // reason: acquires the latest major-sync phase stored by `publish`.
        self.major.load(Ordering::Acquire)
    }

    pub(crate) fn subscribe(&self) -> (bool, broadcast::Receiver<bool>) {
        let current = self.current.lock();
        (current.is_major(), self.events.subscribe())
    }

    pub(crate) fn publish(&self, phase: Phase) {
        let mut current = self.current.lock();
        if *current != phase {
            *current = phase;
            // reason: releases the new major-sync phase to lock-free `is_major` readers.
            self.major.store(phase.is_major(), Ordering::Release);
            drop(self.events.send(phase.is_major()));
        }
    }
}

/// The pinned Frontier subscription buffer holds 16 events.
const CAPACITY: usize = 16;
