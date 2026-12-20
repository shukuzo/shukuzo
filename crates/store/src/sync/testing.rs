//! The effects the tests pass to the stores they build: the observers of synchronizations they
//! register, and the counts of each store's events.

use core::panic::Location;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};

use sp_core::H256;

use crate::sync::{Effect, Event};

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

/// The events of each store, by its directory, since the process started.
static COUNTS: parking_lot::Mutex<Vec<(PathBuf, Counts)>> = parking_lot::Mutex::new(Vec::new());

/// The events one store reported through [`observed`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Counts {
    /// The root requests its states answered.
    pub root_requests: u64,
    /// The roots its states computed.
    pub root_updates: u64,
    /// Its preparation scopes still open.
    pub active_preparations: usize,
    /// The checked root results its preparations hold.
    pub root_results_held: usize,
    /// The prepared runtimes its reads looked up.
    pub runtime_lookups: usize,
    /// The SDK's state requests, by block hash.
    states: BTreeMap<H256, usize>,
}

impl Counts {
    /// The SDK's state requests for block `hash`.
    #[must_use]
    pub fn states(&self, hash: &H256) -> usize {
        self.states.get(hash).copied().unwrap_or(0)
    }

    fn add(&mut self, event: Event) {
        match event {
            Event::RootRequested => self.root_requests += 1,
            Event::RootUpdated => self.root_updates += 1,
            Event::PreparationBegun => self.active_preparations += 1,
            Event::PreparationEnded => self.active_preparations -= 1,
            Event::ResultHeld => self.root_results_held += 1,
            Event::ResultReleased => self.root_results_held -= 1,
            Event::StateAt(hash) => *self.states.entry(hash).or_insert(0) += 1,
            Event::RuntimeLookup => self.runtime_lookups += 1,
        }
    }
}

/// The events `store` reported so far, when it was opened with [`observed`] effects; none
/// otherwise.
#[must_use]
pub fn counts(store: &crate::Store) -> Counts {
    let directory = &store.core().shared.directory;
    COUNTS
        .lock()
        .iter()
        .find(|(held, _)| held == directory)
        .map(|(_, counts)| counts.clone())
        .unwrap_or_default()
}

/// Meets the effects as the tests do: counts each store's events, and calls the observers
/// registered for the path of a synchronization in place of the system call, issuing the call
/// when none is.
///
/// # Errors
///
/// Returns the error of the system call, when no observer stands in for it.
pub fn observed(effect: &Effect<'_>) -> io::Result<()> {
    let synchronization = match effect {
        Effect::Synchronize(synchronization) => synchronization,
        Effect::Event { directory, event } => {
            let mut counts = COUNTS.lock();
            match counts.iter_mut().find(|(held, _)| held == directory) {
                Some((_, counts)) => counts.add(*event),
                None => {
                    let mut fresh = Counts::default();
                    fresh.add(*event);
                    counts.push((directory.to_path_buf(), fresh));
                }
            }
            return Ok(());
        }
    };
    // reason: an observer may open a store, whose synchronizations observe again.
    let observers: Vec<Observer> = OBSERVERS
        .lock()
        .iter()
        .filter(|(root, _)| synchronization.path.starts_with(root))
        .map(|(_, observer)| Arc::clone(observer))
        .collect();
    if observers.is_empty() {
        return crate::sync::issue(effect);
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
