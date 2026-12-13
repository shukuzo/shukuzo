use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::Site;

/// Adds `amount` to the count of `site` on this thread, then runs its hook.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    match site {
        Site::Captured => {
            crate::preparation::tests::CAPTURES
                .set(crate::preparation::tests::CAPTURES.get() + amount);
        }
        Site::EventsPassed { value } => {
            for watched in WATCHED.lock().iter().filter(|watched| watched.value == *value) {
                let _ = watched.passes.fetch_add(amount, Ordering::Relaxed);
            }
        }
        Site::BeforeHistory { state: _ } => {}
    }
    reach(site);
}

/// Runs the hook a test set for `site`.
pub(crate) fn reach(site: Site<'_>) {
    match site {
        Site::BeforeHistory { state } => crate::tables::tests::before_history(state),
        Site::Captured | Site::EventsPassed { value: _ } => {}
    }
}

/// The events values tests watch. A statement passes over its values on the threads that serve
/// it, so the watch spans the process.
static WATCHED: parking_lot::Mutex<Vec<Arc<Watched>>> = parking_lot::Mutex::new(Vec::new());

/// One watched events value and the passes over it so far.
struct Watched {
    value: Vec<u8>,
    passes: AtomicUsize,
}

/// The passes over one events value from its watch's start to its drop.
pub(crate) struct Watch(Arc<Watched>);

impl Watch {
    pub(crate) fn new(value: Vec<u8>) -> Self {
        let watched = Arc::new(Watched { value, passes: AtomicUsize::new(0) });
        WATCHED.lock().push(Arc::clone(&watched));
        Self(watched)
    }

    pub(crate) fn passes(&self) -> usize {
        self.0.passes.load(Ordering::Relaxed)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut watched = WATCHED.lock();
        let at = watched.iter().position(|watched| Arc::ptr_eq(watched, &self.0));
        let _ = watched.swap_remove(at.expect("a watch is kept until dropped"));
    }
}
