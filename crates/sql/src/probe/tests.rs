use core::sync::atomic::{AtomicUsize, Ordering};
use std::os::fd::{AsRawFd as _, RawFd};
use std::sync::Arc;

use crate::probe::Site;

/// Adds `amount` to the count of `site` on this thread, then runs its hook.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    for watched in WATCHED.lock().iter() {
        let matches = match (site, &watched.subject) {
            (Site::Request { socket }, Subject::Request(fd)) => socket.as_raw_fd() == *fd,
            (Site::EventsPassed { value }, Subject::Events(bytes)) => *value == bytes,
            (Site::BodyRead { store }, Subject::Body(owner))
            | (Site::OuterRead { store }, Subject::Outer(owner)) => {
                core::ptr::eq(store, owner.as_ref())
            }
            (Site::Resolve { control }, Subject::Function(owner)) => {
                core::ptr::eq(control, owner.as_ref())
            }
            _ => false,
        };
        if matches {
            let _ = watched.passes.fetch_add(amount, Ordering::Relaxed);
        }
    }
    reach(site);
}

/// Counts `BeforeHistory` captures recorded on the session carrying this extension.
pub(crate) struct HistoryCaptures(pub AtomicUsize);

/// Runs the hook a test set for `site`.
pub(crate) fn reach(site: Site<'_>) {
    match site {
        Site::BeforeHistory { config } => {
            if let Some(captures) = config.get_extension::<HistoryCaptures>() {
                let _ = captures.0.fetch_add(1, Ordering::Relaxed);
            }
            crate::tables::tests::before_history(config);
        }
        Site::Request { socket: _ }
        | Site::EventsPassed { value: _ }
        | Site::BodyRead { store: _ }
        | Site::OuterRead { store: _ }
        | Site::Resolve { control: _ } => {}
    }
}

/// A statement runs on the threads that serve it, so the watch spans the process.
static WATCHED: parking_lot::Mutex<Vec<Arc<Watched>>> = parking_lot::Mutex::new(Vec::new());

enum Subject {
    Request(RawFd),
    Events(Vec<u8>),
    Body(Arc<shukuzo_store::Store>),
    Outer(Arc<shukuzo_store::Store>),
    Function(Arc<crate::session::control::StatementControl>),
}

struct Watched {
    subject: Subject,
    passes: AtomicUsize,
}

pub(crate) struct Watch(Arc<Watched>);

impl Watch {
    pub(crate) fn requests(socket: &std::os::unix::net::UnixStream) -> Self {
        Self::start(Subject::Request(socket.as_raw_fd()))
    }

    pub(crate) fn new(value: Vec<u8>) -> Self {
        Self::start(Subject::Events(value))
    }

    pub(crate) fn bodies(store: &Arc<shukuzo_store::Store>) -> Self {
        Self::start(Subject::Body(Arc::clone(store)))
    }

    pub(crate) fn outers(store: &Arc<shukuzo_store::Store>) -> Self {
        Self::start(Subject::Outer(Arc::clone(store)))
    }

    pub(crate) fn functions(control: &Arc<crate::session::control::StatementControl>) -> Self {
        Self::start(Subject::Function(Arc::clone(control)))
    }

    pub(crate) fn passes(&self) -> usize {
        self.0.passes.load(Ordering::Relaxed)
    }

    fn start(subject: Subject) -> Self {
        let watched = Arc::new(Watched { subject, passes: AtomicUsize::new(0) });
        WATCHED.lock().push(Arc::clone(&watched));
        Self(watched)
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut watched = WATCHED.lock();
        let at = watched.iter().position(|watched| Arc::ptr_eq(watched, &self.0));
        let _ = watched.swap_remove(at.expect("a watch is kept until dropped"));
    }
}
