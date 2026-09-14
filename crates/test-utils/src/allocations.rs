//! The calls a program's global allocator receives, counted per thread and summed per process.
//!
//! A test binary or benchmark declares `#[global_allocator] static ALLOCATOR: Counting<System> =
//! Counting(System);` and reads [`thread`] or [`process`]; this crate declares no allocator, so a
//! binary that does not count allocates as it would without it.
//!
//! Each thread counts into a slot of its own, which only it writes, with a plain load and store:
//! no locked instruction and no cache line another thread writes, so threads allocating at once
//! do not slow each other. A thread takes a free slot at its first call and gives it back when it
//! ends; the slot's counts stay, so a process's sum, every slot's, only grows. A thread's first
//! call registers the destructor that gives its slot back, through the standard library's own
//! allocator, which the counts do not include: a benchmark warms its operation first, so the
//! threads it measures already hold slots. A reading of several counts is not one instant: a
//! thread allocating meanwhile can be in one count and not yet in the next.

use core::alloc::{GlobalAlloc, Layout};
use core::cell::Cell;
use core::marker::PhantomData;
use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::io::Write as _;
use std::rc::Rc;

/// The global allocator `A` counting the calls it receives. A `realloc` counts as one allocation
/// of its new size and one free, so allocations less frees are the blocks left allocated.
pub struct Counting<A>(pub A);

/// Allocator calls: blocks allocated, blocks freed and the bytes the allocations requested.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Calls {
    pub allocations: u64,
    pub frees: u64,
    pub bytes: u64,
}

impl Calls {
    /// The calls made since `earlier`, a reading of the same counts.
    pub fn since(self, earlier: Self) -> Self {
        let since = |now: u64, then: u64| now.checked_sub(then).expect("counts only grow");
        Self {
            allocations: since(self.allocations, earlier.allocations),
            frees: since(self.frees, earlier.frees),
            bytes: since(self.bytes, earlier.bytes),
        }
    }
}

/// The threads alive at once that can count, each in its own slot.
const THREADS: usize = 4096;

#[repr(align(128))]
struct Slot {
    allocations: AtomicU64,
    frees: AtomicU64,
    bytes: AtomicU64,
}

impl Slot {
    const fn new() -> Self {
        Self { allocations: AtomicU64::new(0), frees: AtomicU64::new(0), bytes: AtomicU64::new(0) }
    }

    fn calls(&self) -> Calls {
        Calls {
            allocations: self.allocations.load(Ordering::Relaxed),
            frees: self.frees.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
        }
    }
}

static SLOTS: [Slot; THREADS] = [const { Slot::new() }; THREADS];
/// Which slots a live thread holds, apart from the counts, so a thread looking for a free slot
/// reads no cache line another thread writes on every allocation.
static TAKEN: [AtomicBool; THREADS] = [const { AtomicBool::new(false) }; THREADS];
/// One more than the highest slot ever taken: the slots a sum reads.
static USED: AtomicUsize = AtomicUsize::new(0);
/// The calls of threads whose slot was given back as they end, from thread-local destructors that
/// run after it; every thread adds to it, so it takes locked additions.
static ENDING: Slot = Slot::new();

// reason: const-initialized cells without destructors, which the allocator reads in every state
// of its thread; `RETURN` alone has a destructor, which gives the slot back as the thread ends.
thread_local! {
    static SLOT: Cell<Option<usize>> = const { Cell::new(None) };
    static RETURN: Return = const { Return };
    // reason: scoped measurements need no allocation in the allocator they observe.
    static PEAK: Cell<Measurements> = const { Cell::new(Measurements {
        filtered: None,
        scoped: None,
    }) };
}

#[derive(Clone, Copy)]
struct Measurements {
    filtered: Option<(usize, isize, usize)>,
    scoped: Option<Bytes>,
}

#[derive(Clone, Copy, Default)]
struct Bytes {
    live: i128,
    peak: i128,
}

/// A scoped count of additional live requested bytes on this thread, including allocations
/// freed before a reading. Only layouts of at least the measurement's minimum size count.
/// The guard stays on its originating thread and ends the measurement when dropped.
pub struct Peak(PhantomData<Rc<()>>);

impl Peak {
    /// Allocated bytes less freed bytes since the measurement began. Freeing a pre-existing
    /// allocation counts negatively; a caller includes its starting buffers in its baseline.
    pub fn live(&self) -> isize {
        PEAK.get().filtered.expect("an active byte measurement").1
    }

    /// The greatest additional live byte count since the measurement began. A realloc replaces
    /// its old requested layout with its new one; a separate temporary copy counts in full.
    pub fn bytes(&self) -> usize {
        PEAK.get().filtered.expect("an active byte measurement").2
    }
}

impl Drop for Peak {
    fn drop(&mut self) {
        let mut measurements = PEAK.get();
        measurements.filtered = None;
        PEAK.set(measurements);
    }
}

/// The argument to [`peak`]: a minimum layout size or a closure to measure.
pub trait Measurement<T> {
    /// Starts the filtered guard or runs the measured closure.
    fn measure(self) -> T;
}

/// Measures live requested bytes on the calling thread without changing cumulative counts.
///
/// Passing a minimum layout size returns a [`Peak`] guard that counts net reallocations.
/// Prepare unrelated buffers before starting and retain them until its end. There may be only
/// one filtered measurement on a thread.
///
/// Passing a closure returns its result and the peak increase in live bytes, or `None` without
/// a counting allocator. This form includes both layouts during a successful reallocation,
/// even where it grows in place. Nested closures contribute to their enclosing scope; returning
/// or unwinding restores that scope. Frees of pre-existing allocations lower the live balance.
pub fn peak<T>(measurement: impl Measurement<T>) -> T {
    measurement.measure()
}

impl Measurement<Peak> for usize {
    fn measure(self) -> Peak {
        let mut measurements = PEAK.get();
        assert!(measurements.filtered.is_none(), "one byte measurement per thread");
        measurements.filtered = Some((self, 0, 0));
        PEAK.set(measurements);
        Peak(PhantomData)
    }
}

struct Scope(Option<Bytes>);

impl Drop for Scope {
    fn drop(&mut self) {
        let mut measurements = PEAK.get();
        let measured = measurements.scoped.expect("active allocation scope");
        measurements.scoped = self.0.map(|mut parent| {
            parent.peak = parent.peak.max(parent.live + measured.peak);
            parent.live += measured.live;
            parent
        });
        PEAK.set(measurements);
    }
}

impl<F: FnOnce() -> T, T> Measurement<(T, Option<usize>)> for F {
    fn measure(self) -> (T, Option<usize>) {
        let mut measurements = PEAK.get();
        let _scope = Scope(measurements.scoped);
        measurements.scoped = Some(Bytes::default());
        PEAK.set(measurements);
        let value = self();
        // reason: this scope remains installed until this function returns.
        let measured = PEAK.get().scoped.expect("active allocation scope");
        // reason: the peak starts at zero, and live layouts fit the process's address space.
        let bytes = usize::try_from(measured.peak).expect("allocation peak fits usize");
        (value, if USED.load(Ordering::Relaxed) != 0 { Some(bytes) } else { None })
    }
}

#[inline]
fn changed_bytes(allocated: usize, freed: usize, succeeded: bool) {
    if !succeeded {
        return;
    }
    let _counted = PEAK.try_with(|count| {
        let mut measurements = count.get();
        if measurements.filtered.is_none() && measurements.scoped.is_none() {
            return;
        }
        if let Some((minimum, live, peak)) = measurements.filtered {
            let added = if allocated >= minimum { allocated } else { 0 };
            let removed = if freed >= minimum { freed } else { 0 };
            let live = live + added as isize - removed as isize;
            measurements.filtered = Some((minimum, live, peak.max(live.max(0) as usize)));
        }
        if let Some(mut bytes) = measurements.scoped {
            bytes.live += allocated as i128;
            bytes.peak = bytes.peak.max(bytes.live);
            bytes.live -= freed as i128;
            measurements.scoped = Some(bytes);
        }
        count.set(measurements);
    });
}

struct Return;

impl Drop for Return {
    fn drop(&mut self) {
        if let Some(index) = SLOT.take() {
            TAKEN[index].store(false, Ordering::Release);
        }
    }
}

/// The calling thread's slot, taken at its first call; `None` once the thread gave it back.
#[inline]
fn slot() -> Option<&'static Slot> {
    match SLOT.get() {
        Some(index) => Some(&SLOTS[index]),
        None => take(),
    }
}

#[cold]
fn take() -> Option<&'static Slot> {
    // reason: the first access registers `Return`'s destructor, through the standard library's
    // own allocator, never the global one; it fails once that destructor ran.
    if RETURN.try_with(|_| ()).is_err() {
        return None;
    }
    let free = TAKEN.iter().position(|taken| {
        !taken.load(Ordering::Relaxed)
            && taken.compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed).is_ok()
    });
    let Some(index) = free else {
        // reason: an allocator cannot return an error, and this write allocates nothing.
        let _written: std::io::Result<()> = std::io::stderr()
            .write_all(b"more threads are alive than the allocation counter has slots\n");
        std::process::abort();
    };
    let _ = USED.fetch_max(index + 1, Ordering::Relaxed);
    SLOT.set(Some(index));
    Some(&SLOTS[index])
}

/// Adds `value` to a count only the calling thread writes.
#[inline]
fn add(count: &AtomicU64, value: u64) {
    count.store(count.load(Ordering::Relaxed) + value, Ordering::Relaxed);
}

#[inline]
fn allocated(bytes: usize, freed: u64) {
    match slot() {
        Some(slot) => {
            add(&slot.allocations, 1);
            add(&slot.bytes, bytes as u64);
            if freed > 0 {
                add(&slot.frees, freed);
            }
        }
        None => {
            let _ = ENDING.allocations.fetch_add(1, Ordering::Relaxed);
            let _ = ENDING.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
            let _ = ENDING.frees.fetch_add(freed, Ordering::Relaxed);
        }
    }
}

#[inline]
fn freed() {
    match slot() {
        Some(slot) => add(&slot.frees, 1),
        None => {
            let _ = ENDING.frees.fetch_add(1, Ordering::Relaxed);
        }
    }
}

// SAFETY: counting only observes; every operation delegates to `A` with the caller's arguments, so
// `A`'s `GlobalAlloc` guarantees carry over, and the counters allocate nothing.
unsafe impl<A: GlobalAlloc> GlobalAlloc for Counting<A> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size(), 0);
        // SAFETY: the caller's `alloc` contract is `A`'s.
        let result = unsafe { self.0.alloc(layout) };
        changed_bytes(layout.size(), 0, !result.is_null());
        result
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        allocated(layout.size(), 0);
        // SAFETY: the caller's `alloc_zeroed` contract is `A`'s.
        let result = unsafe { self.0.alloc_zeroed(layout) };
        changed_bytes(layout.size(), 0, !result.is_null());
        result
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        allocated(new_size, 1);
        // SAFETY: the caller's `realloc` contract is `A`'s.
        let result = unsafe { self.0.realloc(ptr, layout, new_size) };
        changed_bytes(new_size, layout.size(), !result.is_null());
        result
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        freed();
        changed_bytes(0, layout.size(), true);
        // SAFETY: the caller's `dealloc` contract is `A`'s.
        unsafe { self.0.dealloc(ptr, layout) }
    }
}

/// What a test learns of each successful allocator call, as addresses and sizes in bytes. The
/// methods run inside the allocator, so they must allocate nothing.
pub trait Hooks {
    fn allocated(&self, ptr: usize, size: usize);
    fn freed(&self, ptr: usize, size: usize);
    fn reallocated(&self, old: usize, old_size: usize, new: usize, new_size: usize);
}

/// [`Counting`] that also forwards each allocation, free and reallocation to `H`.
pub struct Hooked<A, H>(pub Counting<A>, pub H);

// SAFETY: every operation delegates to `Counting<A>`, which delegates to `A` with the caller's
// arguments; the hooks only observe.
unsafe impl<A: GlobalAlloc, H: Hooks> GlobalAlloc for Hooked<A, H> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's `alloc` contract is `A`'s.
        let result = unsafe { self.0.alloc(layout) };
        if !result.is_null() {
            self.1.allocated(result as usize, layout.size());
        }
        result
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller's `alloc_zeroed` contract is `A`'s.
        let result = unsafe { self.0.alloc_zeroed(layout) };
        if !result.is_null() {
            self.1.allocated(result as usize, layout.size());
        }
        result
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller's `realloc` contract is `A`'s.
        let result = unsafe { self.0.realloc(ptr, layout, new_size) };
        if !result.is_null() {
            self.1.reallocated(ptr as usize, layout.size(), result as usize, new_size);
        }
        result
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        self.1.freed(ptr as usize, layout.size());
        // SAFETY: the caller's `dealloc` contract is `A`'s.
        unsafe { self.0.dealloc(ptr, layout) }
    }
}

/// The counts of the calling thread's slot, which keep those of the threads that held it before:
/// the difference of two readings is the thread's calls between them. `None` when no thread
/// counted, as when [`Counting`] is not the global allocator.
pub fn thread() -> Option<Calls> {
    if USED.load(Ordering::Relaxed) == 0 {
        return None;
    }
    slot().map(Slot::calls)
}

/// `function`'s value and the calling thread's allocator calls while it ran: a test binary's tests
/// run as threads of one process, so each counts its own thread.
///
/// # Panics
///
/// When [`Counting`] is not the global allocator.
pub fn counted<T>(function: impl FnOnce() -> T) -> (T, Calls) {
    let before = thread().expect("the counting allocator");
    let value = function();
    let after = thread().expect("the counting allocator");
    (value, after.since(before))
}

/// The calls of every thread of the process since it started; `None` when no thread counted.
pub fn process() -> Option<Calls> {
    let used = USED.load(Ordering::Relaxed);
    if used == 0 {
        return None;
    }
    Some(SLOTS[..used].iter().chain([&ENDING]).fold(
        Calls { allocations: 0, frees: 0, bytes: 0 },
        |sum, slot| {
            let calls = slot.calls();
            Calls {
                allocations: sum.allocations + calls.allocations,
                frees: sum.frees + calls.frees,
                bytes: sum.bytes + calls.bytes,
            }
        },
    ))
}
