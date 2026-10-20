//! The synchronization the tests pass to the stores and node files they build, and the
//! observers they register.

use core::panic::Location;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};

use super::Synchronization;

/// A test observer, called at each synchronization under a directory a test registered.
///
/// It stands in place of the system call, so the power-loss tests model stable storage from the
/// owner's own calls, tests count synchronizations and the node's stop tests pause a database
/// close. Registering is the test's choice that its scratch files, which no power loss reaches,
/// are observed and not synchronized; every other synchronization is issued.
pub type Observer = Arc<dyn Fn(&fs::File, &Path, &'static Location<'static>) + Send + Sync>;

/// Each registered observer with the directory whose synchronizations it observes, in
/// registration order.
static OBSERVERS: parking_lot::Mutex<Vec<(PathBuf, Observer)>> =
    parking_lot::Mutex::new(Vec::new());

/// Synchronizes as the tests do: calls the observers registered for the path of
/// `synchronization` in place of the system call, and issues the call when none is.
///
/// # Errors
///
/// Returns the error of the system call, when no observer stands in for it.
pub fn observed(synchronization: &Synchronization<'_>) -> io::Result<()> {
    // reason: an observer may open a store, whose synchronizations observe again.
    let observers: Vec<Observer> = OBSERVERS
        .lock()
        .iter()
        .filter(|(root, _)| synchronization.path.starts_with(root))
        .map(|(_, observer)| Arc::clone(observer))
        .collect();
    if observers.is_empty() {
        return super::issue(synchronization);
    }
    for observer in &observers {
        observer(synchronization.file, synchronization.path, synchronization.site);
    }
    Ok(())
}

/// Calls `observer` at each synchronization under the existing directory `root` that goes
/// through [`observed`], until the returned registration drops.
///
/// It runs after the observers registered before it. Tests run as threads of one process, each in its own scratch directory, so a test observes only its own
/// synchronizations and removes only its own observer, also when it panics. The root is
/// canonicalized as a store canonicalizes its directory, whose paths it synchronizes.
#[must_use = "the observer is removed when the registration drops"]
pub fn observe(root: &Path, observer: Observer) -> Observing {
    let root = fs::canonicalize(root).expect("an observed directory exists");
    OBSERVERS.lock().push((root, Arc::clone(&observer)));
    Observing(observer)
}

/// One registered observer, removed when dropped.
#[clippy::has_significant_drop]
pub struct Observing(Observer);

impl core::fmt::Debug for Observing {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Observing").finish_non_exhaustive()
    }
}

impl Drop for Observing {
    fn drop(&mut self) {
        let mut observers = OBSERVERS.lock();
        let registered = observers
            .iter()
            .position(|(_, held)| Arc::ptr_eq(held, &self.0))
            .expect("a registration's observer is registered until it drops");
        #[expect(
            clippy::disallowed_methods,
            reason = "registered is a position found in observers just above"
        )]
        let _ = observers.remove(registered);
    }
}
