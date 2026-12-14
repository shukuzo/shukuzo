use std::sync::Arc;

use parking_lot::Mutex;

use crate::probe::Site;

/// The counts and hooks of one value, shared by its clones: a value hands a clone to the threads
/// and tasks that count into it.
#[derive(Clone, Default)]
pub(crate) struct Table(Arc<Mutex<Entries>>);

/// The counts of each site, and the hooks the next reach of a site runs.
#[derive(Default)]
struct Entries {
    counts: Vec<(Site, usize)>,
    hooks: Vec<(Site, Box<dyn FnOnce() + Send>)>,
}

impl core::fmt::Debug for Table {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("Table").field(&self.0.lock().counts).finish()
    }
}

impl Table {
    /// Adds `amount` to the count of `site`, then runs the hook set for it.
    pub(crate) fn count(&self, site: Site, amount: usize) {
        let mut entries = self.0.lock();
        match entries.counts.iter_mut().find(|(counted, _)| *counted == site) {
            Some((_, count)) => *count += amount,
            None => entries.counts.push((site, amount)),
        }
        drop(entries);
        self.reach(site);
    }

    /// Runs the hook set for `site`, outside the table's lock, so the hook may wait for the test.
    pub(crate) fn reach(&self, site: Site) {
        let mut entries = self.0.lock();
        let hook = entries
            .hooks
            .iter()
            .position(|(set, _)| *set == site)
            .map(|at| entries.hooks.remove(at).1);
        drop(entries);
        if let Some(hook) = hook {
            hook();
        }
    }

    /// The count of `site` so far.
    pub(crate) fn counted(&self, site: Site) -> usize {
        self.0
            .lock()
            .counts
            .iter()
            .find(|(counted, _)| *counted == site)
            .map_or(0, |(_, count)| *count)
    }

    /// Runs `hook` at the next reach of `site`.
    pub(crate) fn once<F: FnOnce() + Send + 'static>(&self, site: Site, hook: F) {
        self.0.lock().hooks.push((site, Box::new(hook)));
    }
}
