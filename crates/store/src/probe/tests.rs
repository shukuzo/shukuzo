//! The one table of the store's probes: a count, a live count and the hooks of each site.
//!
//! Each thread counts into a table of its own unless a test shares its table with a pool's
//! threads; a value with a `Counted` field counts into the table that field holds. Counting
//! allocates nothing once a site has its entry, so a test that measures its thread's heap
//! measures the code and not the probes.

use core::fmt::{self, Write as _};
use core::hash::Hasher as _;
use std::collections::HashMap;
use std::hash::DefaultHasher;
use std::sync::Arc;
use std::thread::ThreadId;

use arc_swap::ArcSwapOption;
use parking_lot::Mutex;

use super::Site;

/// What a hook asks for after it ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Hooked {
    /// Run again at the next site.
    Again,
    /// Remove the hook.
    Done,
}

/// A hook, run at every site counted, reached or held in its table with the amount (zero for a
/// site reached), until it answers [`Hooked::Done`].
type Hook = dyn Fn(Site<'_>, usize) -> Hooked + Send + Sync;

/// A hook with the number it was added under and, for a hook that runs once, the key it waits
/// under.
type Added = (u64, Option<u64>, Arc<Hook>);

/// The threads a live entry tells apart; a test that holds a site on more threads at once counts
/// the rest together.
const THREADS: usize = 8;

/// Sites a table has room for before counting a new one allocates.
const SITES: usize = 1024;

/// How much of one site is alive, counting the guards taken since the table's last mark.
#[derive(Debug, Default)]
struct Live {
    /// The mark the guards counted here were taken after.
    mark: u64,
    /// The amount alive now.
    now: usize,
    /// The most alive at once since the mark or the last clear.
    peak: usize,
    /// The guards alive now.
    guards: usize,
    /// The most guards alive at once since the mark or the last clear.
    peak_guards: usize,
    /// The amount alive now that each of the first threads holds.
    threads: [(Option<ThreadId>, usize); THREADS],
}

impl Live {
    /// The amount `thread` holds.
    fn of(&mut self, thread: ThreadId) -> &mut usize {
        let at = self
            .threads
            .iter()
            .position(|(held, _)| *held == Some(thread))
            .or_else(|| self.threads.iter().position(|(held, _)| held.is_none()))
            .unwrap_or(THREADS - 1);
        let (held, amount) = &mut self.threads[at];
        *held = Some(thread);
        amount
    }
}

/// The counts and hooks of one table.
struct Tally {
    /// The count of each site, by its key.
    counts: HashMap<u64, usize>,
    /// The amount alive of each site, by its key.
    live: HashMap<u64, Live>,
    /// The largest amount counted at once of each site since the last mark, by its key.
    largest: HashMap<u64, usize>,
    /// The hooks, shared whole with the sites that run them.
    hooks: Arc<Vec<Added>>,
    /// The number of the next hook.
    next: u64,
    /// The number of the last mark.
    mark: u64,
}

impl fmt::Debug for Tally {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tally")
            .field("counts", &self.counts)
            .field("hooks", &self.hooks.len())
            .finish_non_exhaustive()
    }
}

impl Tally {
    /// A tally with room for `sites` sites before counting a new one allocates.
    fn with_room(sites: usize) -> Self {
        Self {
            counts: HashMap::with_capacity(sites),
            live: HashMap::with_capacity(sites),
            largest: HashMap::with_capacity(sites),
            hooks: Arc::new(Vec::new()),
            next: 0,
            mark: 0,
        }
    }
}

/// A table of counts and hooks, which every clone shares.
///
/// A value's own table starts empty, so the values a measured call builds allocate no room for
/// sites they may never count; a thread's table starts with room for [`SITES`].
#[derive(Debug, Clone)]
pub(crate) struct Table(Arc<Mutex<Tally>>);

impl Default for Table {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Tally::with_room(0))))
    }
}

/// Hashes what a site renders, without allocating.
struct Keyed(DefaultHasher);

impl fmt::Write for Keyed {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        self.0.write(s.as_bytes());
        Ok(())
    }
}

/// The key a rendering is counted under.
fn named(name: impl fmt::Display) -> u64 {
    let mut keyed = Keyed(DefaultHasher::new());
    write!(keyed, "{name}").expect("hashing a rendering cannot fail");
    keyed.0.finish()
}

/// The key a site is counted under: its rendering, hashed.
fn key(site: Site<'_>) -> u64 {
    let mut keyed = Keyed(DefaultHasher::new());
    write!(keyed, "{site:?}").expect("hashing a rendering cannot fail");
    keyed.0.finish()
}

impl Table {
    /// Adds `amount` to the count of `site` and runs the hooks.
    pub(crate) fn count(&self, site: Site<'_>, amount: usize) {
        {
            let key = key(site);
            let mut tally = self.0.lock();
            let largest = tally.largest.entry(key).or_default();
            *largest = (*largest).max(amount);
            *tally.counts.entry(key).or_default() += amount;
        }
        self.run(site, amount);
    }

    /// Runs the hooks at `site`.
    pub(crate) fn reach(&self, site: Site<'_>) {
        self.run(site, 0);
    }

    /// Runs every hook of the table, then every hook added for all threads, outside the
    /// table's lock, so a hook may count, reach or wait for another thread that does.
    fn run(&self, site: Site<'_>, amount: usize) {
        let hooks = Arc::clone(&self.0.lock().hooks);
        for (number, _, hook) in hooks.iter() {
            if hook(site, amount) == Hooked::Done {
                self.off(*number);
            }
        }
        if let Some(everywhere) = &*EVERYWHERE.load() {
            for (_, _, hook) in everywhere.iter() {
                let _ = hook(site, amount);
            }
        }
    }

    /// Counts `amount` of `site` alive on this thread until the guard drops.
    pub(crate) fn held(&self, site: Site<'_>, amount: usize) -> Held {
        let key = key(site);
        let thread = std::thread::current().id();
        let mark = {
            let mut tally = self.0.lock();
            *tally.counts.entry(key).or_default() += amount;
            let mark = tally.mark;
            let live = tally.live.entry(key).or_default();
            if live.mark != mark {
                *live = Live { mark, ..Live::default() };
            }
            live.now += amount;
            live.peak = live.peak.max(live.now);
            live.guards += 1;
            live.peak_guards = live.peak_guards.max(live.guards);
            *live.of(thread) += amount;
            mark
        };
        self.run(site, amount);
        Held { _guard: Some(Guard { table: self.clone(), key, thread, amount, mark }) }
    }

    /// Starts a measurement: from here on, the live amounts and guards count only the guards
    /// taken after this call, and the largest amounts only the counts made after it.
    pub(crate) fn mark(&self) {
        let mut tally = self.0.lock();
        tally.mark += 1;
        tally.largest.clear();
    }

    /// Reads the live entry of `site` since the last mark.
    fn live_of<T>(&self, site: Site<'_>, read: impl FnOnce(&mut Live) -> T) -> Option<T> {
        let mut tally = self.0.lock();
        let mark = tally.mark;
        tally.live.get_mut(&key(site)).filter(|live| live.mark == mark).map(read)
    }

    /// The count of `site`.
    pub(crate) fn counted(&self, site: Site<'_>) -> usize {
        self.0.lock().counts.get(&key(site)).copied().unwrap_or(0)
    }

    /// The amount of `site` alive now.
    pub(crate) fn live(&self, site: Site<'_>) -> usize {
        self.live_of(site, |live| live.now).unwrap_or(0)
    }

    /// The most of `site` alive at once since the mark or the last clear.
    pub(crate) fn peak(&self, site: Site<'_>) -> usize {
        self.live_of(site, |live| live.peak).unwrap_or(0)
    }

    /// The guards of `site` alive now.
    pub(crate) fn guards(&self, site: Site<'_>) -> usize {
        self.live_of(site, |live| live.guards).unwrap_or(0)
    }

    /// The most guards of `site` alive at once since the mark or the last clear.
    pub(crate) fn peak_guards(&self, site: Site<'_>) -> usize {
        self.live_of(site, |live| live.peak_guards).unwrap_or(0)
    }

    /// The amount of `site` alive now that the calling thread holds.
    pub(crate) fn live_here(&self, site: Site<'_>) -> usize {
        let thread = std::thread::current().id();
        self.live_of(site, |live| *live.of(thread)).unwrap_or(0)
    }

    /// The largest amount counted at once of `site` since the last mark.
    pub(crate) fn largest(&self, site: Site<'_>) -> usize {
        self.0.lock().largest.get(&key(site)).copied().unwrap_or(0)
    }

    /// Sets the count of `site` to zero and its peaks to what is alive now.
    pub(crate) fn clear(&self, site: Site<'_>) {
        let key = key(site);
        let mut tally = self.0.lock();
        let _ = tally.counts.remove(&key);
        if let Some(live) = tally.live.get_mut(&key) {
            live.peak = live.now;
            live.peak_guards = live.guards;
        }
    }

    /// Adds a hook, run at every site of this table until it answers [`Hooked::Done`], and
    /// returns the number [`Table::off`] removes it by.
    pub(crate) fn on(
        &self,
        hook: impl Fn(Site<'_>, usize) -> Hooked + Send + Sync + 'static,
    ) -> u64 {
        self.add(None, Arc::new(hook))
    }

    /// Adds `hook`, waiting under `wanted` if it runs once.
    fn add(&self, wanted: Option<u64>, hook: Arc<Hook>) -> u64 {
        let mut tally = self.0.lock();
        let number = tally.next;
        tally.next += 1;
        Arc::make_mut(&mut tally.hooks).push((number, wanted, hook));
        number
    }

    /// Removes the hooks `remove` accepts.
    fn remove(&self, remove: impl Fn(&Added) -> bool) {
        let mut tally = self.0.lock();
        if tally.hooks.iter().any(&remove) {
            Arc::make_mut(&mut tally.hooks).retain(|added| !remove(added));
        }
    }

    /// Removes the hook numbered `number`.
    pub(crate) fn off(&self, number: u64) {
        self.remove(|(held, _, _)| *held == number);
    }

    /// Removes every hook.
    pub(crate) fn off_all(&self) {
        self.remove(|_| true);
    }

    /// Whether the hook numbered `number` is not yet done.
    pub(crate) fn has(&self, number: u64) -> bool {
        self.0.lock().hooks.iter().any(|(held, _, _)| *held == number)
    }

    /// Adds a hook that runs `run` once, at the first site rendered as `site` is.
    pub(crate) fn once(&self, site: Site<'_>, run: impl FnOnce() + Send + 'static) {
        let wanted = key(site);
        let _ = self.add(Some(wanted), run_once(move |site| key(*site) == wanted, move |_| run()));
    }

    /// Adds a hook that runs `run` once, at the first site `at` accepts, waiting under `name`.
    pub(crate) fn once_at(
        &self,
        name: &str,
        at: impl Fn(&Site<'_>) -> bool + Send + Sync + 'static,
        run: impl FnOnce(Site<'_>) + Send + 'static,
    ) {
        let _ = self.add(Some(named(name)), run_once(at, run));
    }

    /// Reaches `site`, and fails it as a read the system interrupted when a hook added by
    /// [`Table::once`] waited there.
    pub(crate) fn failure(&self, site: Site<'_>) -> Option<crate::StoreError> {
        let armed = self.waiting(site);
        self.reach(site);
        if armed {
            Some(crate::StoreError::Read(std::io::Error::from(std::io::ErrorKind::Interrupted)))
        } else {
            None
        }
    }

    /// Whether a hook added by [`Table::once`] still waits at `site`.
    pub(crate) fn waiting(&self, site: Site<'_>) -> bool {
        let wanted = key(site);
        self.0.lock().hooks.iter().any(|(_, at, _)| *at == Some(wanted))
    }

    /// Whether a hook added by [`Table::once_at`] still waits under `name`.
    pub(crate) fn waiting_named(&self, name: &str) -> bool {
        let wanted = named(name);
        self.0.lock().hooks.iter().any(|(_, at, _)| *at == Some(wanted))
    }

    /// Removes the hooks added by [`Table::once`] that still wait at `site`.
    pub(crate) fn forget(&self, site: Site<'_>) {
        let wanted = key(site);
        self.remove(|(_, at, _)| *at == Some(wanted));
    }

    /// Removes the hooks added by [`Table::once_at`] that still wait under `name`.
    pub(crate) fn forget_named(&self, name: &str) {
        let wanted = named(name);
        self.remove(|(_, at, _)| *at == Some(wanted));
    }
}

/// A hook that runs `run` at the first site `at` accepts, and is done then.
fn run_once(
    at: impl Fn(&Site<'_>) -> bool + Send + Sync + 'static,
    run: impl FnOnce(Site<'_>) + Send + 'static,
) -> Arc<Hook> {
    let run = Mutex::new(Some(run));
    Arc::new(move |site, _| {
        if !at(&site) {
            return Hooked::Again;
        }
        let taken = run.lock().take();
        if let Some(run) = taken {
            run(site);
        }
        Hooked::Done
    })
}

/// A tally that a hook keeps from the sites of the calling thread's table, until it drops.
#[derive(Debug)]
#[clippy::has_significant_drop]
pub(crate) struct Watch<T> {
    /// The table the hook runs in.
    table: Table,
    /// The number of the hook.
    number: u64,
    /// The tally.
    state: Arc<Mutex<T>>,
}

impl<T: Clone + Default + Send + 'static> Watch<T> {
    /// Starts to keep a tally that `update` changes at every site, from `T::default()`.
    pub(crate) fn new(update: impl Fn(&mut T, Site<'_>, usize) + Send + Sync + 'static) -> Self {
        Self::from(T::default(), update)
    }

    /// Starts to keep a tally that `update` changes at every site of the calling thread's table,
    /// from `initial`.
    pub(crate) fn from(
        initial: T,
        update: impl Fn(&mut T, Site<'_>, usize) + Send + Sync + 'static,
    ) -> Self {
        let table = here();
        let state = Arc::new(Mutex::new(initial));
        let kept = Arc::clone(&state);
        let number = table.on(move |site, amount| {
            update(&mut kept.lock(), site, amount);
            Hooked::Again
        });
        Self { table, number, state }
    }

    /// The tally so far.
    pub(crate) fn get(&self) -> T {
        self.state.lock().clone()
    }
}

impl<T> Drop for Watch<T> {
    fn drop(&mut self) {
        self.table.off(self.number);
    }
}

/// The hooks every thread runs, whatever table it counts into.
static EVERYWHERE: ArcSwapOption<Vec<Added>> = ArcSwapOption::const_empty();

/// The number of the next hook added for every thread; its lock orders the changes to
/// [`EVERYWHERE`].
static NEXT_EVERYWHERE: Mutex<u64> = Mutex::new(0);

/// A hook that every thread runs at every site until it drops, for the tests that watch work on
/// threads they cannot name. It sees the sites of every test that runs at the same time, so it
/// keeps what it tells apart as its own: a value's address, a directory, or a property no test
/// may break.
#[derive(Debug)]
#[clippy::has_significant_drop]
pub(crate) struct Everywhere(u64);

impl Everywhere {
    /// Adds `hook` for every thread.
    pub(crate) fn on(hook: impl Fn(Site<'_>, usize) + Send + Sync + 'static) -> Self {
        let mut next = NEXT_EVERYWHERE.lock();
        let number = *next;
        *next += 1;
        let mut hooks = EVERYWHERE.load_full().map_or_else(Vec::new, |hooks| (*hooks).clone());
        hooks.push((
            number,
            None,
            Arc::new(move |site, amount| {
                hook(site, amount);
                Hooked::Again
            }),
        ));
        EVERYWHERE.store(Some(Arc::new(hooks)));
        Self(number)
    }

    /// Keeps a tally that `update` changes at every site of every thread, from `T::default()`.
    pub(crate) fn watch<T: Default + Send + 'static>(
        update: impl Fn(&mut T, Site<'_>, usize) + Send + Sync + 'static,
    ) -> (Self, Arc<Mutex<T>>) {
        let state = Arc::new(Mutex::new(T::default()));
        let kept = Arc::clone(&state);
        (Self::on(move |site, amount| update(&mut kept.lock(), site, amount)), state)
    }
}

impl Drop for Everywhere {
    fn drop(&mut self) {
        let _next = NEXT_EVERYWHERE.lock();
        let mut hooks = EVERYWHERE.load_full().map_or_else(Vec::new, |hooks| (*hooks).clone());
        hooks.retain(|(number, _, _)| *number != self.0);
        EVERYWHERE.store(if hooks.is_empty() { None } else { Some(Arc::new(hooks)) });
    }
}

/// An amount of a site alive until it drops; the default holds nothing.
#[derive(Debug, Default)]
#[clippy::has_significant_drop]
pub(crate) struct Held {
    /// The amount counted, which the drop takes back.
    _guard: Option<Guard>,
}

/// The amount of a site that a [`Held`] counts.
#[derive(Debug)]
struct Guard {
    /// The table that counts it.
    table: Table,
    /// The key of the site it counts.
    key: u64,
    /// The thread that took it.
    thread: ThreadId,
    /// The amount it counts.
    amount: usize,
    /// The mark it was taken after.
    mark: u64,
}

impl Drop for Guard {
    fn drop(&mut self) {
        let mut tally = self.table.0.lock();
        if let Some(live) = tally.live.get_mut(&self.key)
            && live.mark == self.mark
        {
            live.now -= self.amount;
            live.guards -= 1;
            *live.of(self.thread) -= self.amount;
        }
    }
}

thread_local! {
    /// The table this thread counts into.
    static CURRENT: Mutex<Table> = Mutex::new(Table(Arc::new(Mutex::new(Tally::with_room(SITES)))));
}

/// The table the calling thread counts into.
pub(crate) fn here() -> Table {
    CURRENT.with(|current| current.lock().clone())
}

/// Makes the calling thread count into `table`.
pub(crate) fn enter(table: &Table) {
    CURRENT.with(|current| *current.lock() = table.clone());
}

/// Makes the threads of `pools` count into the calling thread's table.
pub(crate) fn share(pools: &[&rayon::ThreadPool]) {
    let table = here();
    for pool in pools {
        let _ = pool.broadcast(|_| enter(&table));
    }
}

/// Adds `amount` to the count of `site` in the calling thread's table.
pub(crate) fn count(site: Site<'_>, amount: usize) {
    here().count(site, amount);
}

/// Runs the hooks of the calling thread's table at `site`.
pub(crate) fn reach(site: Site<'_>) {
    here().reach(site);
}

/// Counts `amount` of `site` alive in the calling thread's table until the guard drops.
pub(crate) fn held(site: Site<'_>, amount: usize) -> Held {
    here().held(site, amount)
}

/// The count of `site` in the calling thread's table.
pub(crate) fn counted(site: Site<'_>) -> usize {
    here().counted(site)
}

/// Sets the count of `site` in the calling thread's table to zero.
pub(crate) fn clear(site: Site<'_>) {
    here().clear(site);
}

/// The count of `site` in the calling thread's table, which starts again from zero.
pub(crate) fn take(site: Site<'_>) -> usize {
    let table = here();
    let counted = table.counted(site);
    table.clear(site);
    counted
}

/// Adds a hook to the calling thread's table, and returns its number.
pub(crate) fn on(hook: impl Fn(Site<'_>, usize) -> Hooked + Send + Sync + 'static) -> u64 {
    here().on(hook)
}

/// Whether the hook numbered `number` in the calling thread's table is not yet done.
pub(crate) fn has(number: u64) -> bool {
    here().has(number)
}

/// Adds a hook to the calling thread's table that runs `run` once, at the first `site`.
pub(crate) fn once(site: Site<'_>, run: impl FnOnce() + Send + 'static) {
    here().once(site, run);
}

/// Adds a hook to the calling thread's table that runs `run` once, at the first site `at`
/// accepts, waiting under `name`.
pub(crate) fn once_at(
    name: &str,
    at: impl Fn(&Site<'_>) -> bool + Send + Sync + 'static,
    run: impl FnOnce(Site<'_>) + Send + 'static,
) {
    here().once_at(name, at, run);
}

/// Whether a hook added by [`once`] still waits at `site` in the calling thread's table.
pub(crate) fn waiting(site: Site<'_>) -> bool {
    here().waiting(site)
}

/// Whether a hook added by [`once_at`] still waits under `name` in the calling thread's table.
pub(crate) fn waiting_named(name: &str) -> bool {
    here().waiting_named(name)
}

/// Removes the hooks added by [`once`] that still wait at `site` in the calling thread's table.
pub(crate) fn forget(site: Site<'_>) {
    here().forget(site);
}

/// Removes the hooks added by [`once_at`] that still wait under `name` in the calling thread's
/// table.
pub(crate) fn forget_named(name: &str) {
    here().forget_named(name);
}
