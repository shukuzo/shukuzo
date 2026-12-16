//! Thread-local pause hooks of the store's synchronization tests.

use std::sync::Arc;

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;

use crate::probe::Site;

/// What a hook asks for after it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hooked {
    /// Run again at the next site.
    Again,
    /// Remove the hook.
    Done,
}

/// A hook, run at every site reached in this thread's table until it answers [`Hooked::Done`].
type Hook = dyn Fn(Site) -> Hooked + Send + Sync;

/// The hooks of one thread.
#[derive(Default)]
struct Hooks {
    /// The hooks, shared whole with the sites that run them.
    hooks: Arc<Vec<(u64, Arc<Hook>)>>,
    /// The number of the next hook.
    next: u64,
}

/// A thread's hook table, shared across clones.
#[derive(Clone, Default)]
struct Table(Arc<Mutex<Hooks>>);

impl Table {
    fn reach(&self, site: Site) {
        let hooks = Arc::clone(&self.0.lock().hooks);
        for (number, hook) in hooks.iter() {
            if hook(site) == Hooked::Done {
                self.off(*number);
            }
        }
    }

    fn on<F: Fn(Site) -> Hooked + Send + Sync + 'static>(&self, hook: F) {
        let mut state = self.0.lock();
        let number = state.next;
        state.next += 1;
        Arc::make_mut(&mut state.hooks).push((number, Arc::new(hook)));
    }

    fn off(&self, number: u64) {
        let mut state = self.0.lock();
        if state.hooks.iter().any(|(held, _)| *held == number) {
            Arc::make_mut(&mut state.hooks).retain(|(held, _)| *held != number);
        }
    }

    fn once<F: FnOnce() + Send + 'static>(&self, wanted: Site, run: F) {
        let run = Mutex::new(Some(run));
        self.on(move |site| {
            if site != wanted {
                return Hooked::Again;
            }
            let taken = run.lock().take();
            if let Some(run) = taken {
                run();
            }
            Hooked::Done
        });
    }
}

thread_local! {
    /// The hook table of the calling thread.
    static CURRENT: Table = Table::default();
}

fn here() -> Table {
    CURRENT.with(Table::clone)
}

/// Builds the calling thread's hook table and its arc-swap debt node, which the thread's first
/// load of any `ArcSwap` allocates unless an exited thread left one.
pub(crate) fn prepare() {
    drop(here());
    drop(ArcSwapOption::<()>::const_empty().load());
}

/// Runs the hooks of the calling thread's table at `site`.
pub(crate) fn reach(site: Site) {
    here().reach(site);
}

/// Adds a hook to the calling thread's table.
pub(crate) fn on<F: Fn(Site) -> Hooked + Send + Sync + 'static>(hook: F) {
    here().on(hook);
}

/// Adds a hook to the calling thread's table that runs `run` once, at the first `site`.
pub(crate) fn once<F: FnOnce() + Send + 'static>(site: Site, run: F) {
    here().once(site, run);
}
