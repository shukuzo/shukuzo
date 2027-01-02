//! The global allocator of every Shukuzo process, and the bound on what a query process maps.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entries 1 and 7: implement GlobalAlloc, wrap jemalloc extent hooks, export malloc_conf and exit on failure"
)]

use core::alloc::{GlobalAlloc, Layout};
use core::ffi::{CStr, c_uint, c_void};
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicI32, AtomicPtr, AtomicU32, AtomicUsize, Ordering};
use std::io::{self, Error};
use std::os::fd::{BorrowedFd, FromRawFd as _, IntoRawFd as _, OwnedFd};
use std::os::unix::net::UnixStream;

use rustix::net::{self, RecvFlags, SendFlags};
use rustix::param;
use rustix::process::{self, Resource, Rlimit};
use shukuzo_platform::lock::{self, Guard, Lock};
use shukuzo_platform::process::Begin;
use tikv_jemalloc_sys::extent_hooks_t;
use tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
static MALLOC_CONF: Option<&u8> = b"background_thread:true,thp:never,dirty_decay_ms:1000\0".first();

// Nothing else refers to the object that makes jemalloc serve C's `malloc` too.
#[cfg(target_os = "macos")]
#[used]
static ZONE: unsafe extern "C" fn() = {
    unsafe extern "C" {
        fn _rjem_je_zone_register();
    }
    _rjem_je_zone_register
};

const PLATFORM: Jemalloc = Jemalloc;

/// Exit status reserved for a worker whose allocation failed.
pub const EXIT_ALLOCATION: i32 = 75;

/// Step to which soft writable memory limits round up.
pub const GRANT_BYTES: usize = 2 << 20;

/// Minimum headroom kept above the kernel's data count for unhooked mappings.
pub const HEAD_BYTES: usize = 32 << 20;

/// Denominator for proportional headroom (`count / 128`) above [`HEAD_BYTES`].
pub const HEAD_DIVISOR: usize = 128;

/// Reserve kept above `count + want` for jemalloc's next unhooked `base` block and alignment.
#[must_use]
pub fn reserve_bytes() -> usize {
    // reason: synchronizes with the largest base block published under the grant mutex.
    next_base_reserve(BASE_BLOCK.load(Ordering::Acquire))
}

/// Upper bound on [`reserve_bytes`] after jemalloc maps `base_growth` additional `base` bytes.
#[cfg(feature = "testing")]
#[must_use]
pub const fn base_reserve_bound(before: usize, base_growth: usize) -> usize {
    if base_growth == 0 {
        return before;
    }
    let bound = next_base_reserve(base_growth.saturating_add(HUGEPAGE_BYTES));
    if bound > before { bound } else { before }
}

/// Headroom kept above `count` for unhooked mappings, rounded up to [`GRANT_BYTES`].
#[must_use]
pub fn head_bytes(count: usize) -> Option<usize> {
    let doubled = reserve_bytes().checked_mul(2)?;
    let scaled = count / HEAD_DIVISOR;
    HEAD_BYTES.max(scaled).max(doubled).checked_next_multiple_of(GRANT_BYTES)
}

/// Grant socket operation requesting a higher soft writable memory limit.
pub const OP_UP: u8 = 1;

/// Grant socket operation reporting a lowered soft writable memory limit.
pub const OP_DOWN: u8 = 2;

/// Grant socket operation requesting immediately free pool memory without preempting SQL workers.
pub const OP_TRY_UP: u8 = 4;

/// Fixed wire size of a grant message: one opcode byte plus two little-endian `u64` limits.
pub const MESSAGE_BYTES: usize = 1 + 2 * REPLY_BYTES;

/// Fixed wire size of a grant reply: one little-endian `u64` limit (`0` when refused).
pub const REPLY_BYTES: usize = size_of::<u64>();

/// A grant request read from the worker socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GrantMessage {
    /// Whether the worker asks for more memory or gives it back.
    pub op: u8,
    /// Minimum required limit on growth, or the new limit on release.
    pub first: usize,
    /// Preferred limit on growth, or zero on release.
    pub second: usize,
}

/// Reads the operation and both limits from a grant request.
pub fn decode_message(message: &[u8; MESSAGE_BYTES]) -> GrantMessage {
    let [op, limits @ ..] = message;
    let [first, second] = limits
        .as_chunks::<REPLY_BYTES>()
        .0
        .first_chunk::<2>()
        .expect("each request contains two limits");
    GrantMessage { op: *op, first: limit(*first), second: limit(*second) }
}

fn limit(bytes: [u8; REPLY_BYTES]) -> usize {
    usize::try_from(u64::from_le_bytes(bytes)).unwrap_or(usize::MAX)
}

/// What a mapping made outside the allocator takes.
#[derive(Clone, Copy)]
pub enum Mapping<'thing> {
    /// Bytes of memory, which the pool grants.
    Memory(usize),
    /// Bytes of a file mapped privately and never written. The kernel counts them as data until
    /// they are read-only, but their pages stay the file's, so the pool grants nothing for them.
    File { bytes: usize, apart: &'thing Apart },
    /// Bytes of memory at the start of an address range, and the rest of the range, which no
    /// access reaches yet.
    Reserved { bytes: usize, rest: usize, apart: &'thing Apart },
}

/// Address space of one mapped thing that the kernel counts and the pool grants nothing for.
///
/// It outlives the thing, whose owner says with [`Apart::unmap`] that the thing goes.
#[derive(Default)]
#[clippy::has_significant_drop]
pub struct Apart {
    #[expect(clippy::disallowed_types, reason = "one number, updated under GRANT")]
    bytes: AtomicUsize,
    /// Whether the thing is being mapped or unmapped, so that the kernel may count less of it.
    #[expect(clippy::disallowed_types, reason = "one state, updated under GRANT")]
    flies: AtomicBool,
}

#[derive(Clone, Copy)]
enum After {
    Stand,
    End,
}

impl Apart {
    /// Counts `bytes` of it as memory from now on, inside the attempt that they were granted for.
    pub fn commit(&self, bytes: usize) {
        let mut lock = ledger();
        let rest = self.held().saturating_sub(bytes);
        if self.hold(&mut lock, rest).is_err() {
            exit_grant();
        }
    }

    /// Says that the thing is about to be unmapped, after which this ends.
    pub fn unmap(&self) {
        let mut lock = ledger();
        if self.held() != 0 {
            self.take_off(&mut lock);
        }
    }

    fn held(&self) -> usize {
        // reason: only changes under the `GRANT` lock.
        self.bytes.load(Ordering::Relaxed)
    }

    /// Changes the number here and in the ledger.
    fn hold(&self, lock: &mut Ledger, bytes: usize) -> io::Result<()> {
        let held = self.held();
        if bytes == held {
            return Ok(());
        }
        lock.leave_apart(lock.apart - held + bytes)?;
        // reason: only changes under the `GRANT` lock.
        self.bytes.store(bytes, Ordering::Relaxed);
        Ok(())
    }

    fn take_off(&self, lock: &mut Ledger) {
        // reason: only changes under the `GRANT` lock.
        if !self.flies.swap(true, Ordering::Relaxed) {
            lock.in_flight += 1;
        }
    }

    /// Ends the flight, keeping the count apart if `after` is [`After::Stand`].
    fn land(&self, after: After) {
        {
            let mut lock = ledger();
            if matches!(after, After::End) && self.hold(&mut lock, 0).is_err() {
                exit_grant();
            }
            // reason: only changes under the `GRANT` lock.
            if self.flies.swap(false, Ordering::Relaxed) {
                lock.in_flight -= 1;
            }
        }
        settle_down_nonblocking();
    }
}

impl Drop for Apart {
    fn drop(&mut self) {
        if *self.flies.get_mut() || *self.bytes.get_mut() != 0 {
            self.land(After::End);
        }
    }
}

/// The most writable data jemalloc maps for `bytes` of live allocations: its size classes round
/// a request up by at most a quarter.
#[must_use]
pub const fn mapped_bytes(bytes: usize) -> usize {
    bytes.saturating_add(bytes / 4)
}

// reason: barrier keeping the failure path out of successful allocations under LTO.
#[cold]
#[inline(never)]
fn failed() -> *mut u8 {
    // reason: only allocation failure observes the socket outside settlement.
    if GRANTS.load(Ordering::Acquire) >= 0_i32 {
        // SAFETY: _exit takes any status and runs no cleanup that might allocate.
        unsafe { libc::_exit(EXIT_ALLOCATION) }
    }
    ptr::null_mut()
}

/// The platform allocator for a Shukuzo process.
pub struct Allocator;

// SAFETY: every operation delegates unchanged to the same global allocator.
unsafe impl GlobalAlloc for Allocator {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller supplied a valid nonzero layout.
        let pointer = unsafe { PLATFORM.alloc(layout) };
        if pointer.is_null() {
            return failed();
        }
        pointer
    }

    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: the caller supplied a valid nonzero layout.
        let pointer = unsafe { PLATFORM.alloc_zeroed(layout) };
        if pointer.is_null() {
            return failed();
        }
        pointer
    }

    #[inline]
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the caller returns a live allocation with its original layout.
        unsafe { PLATFORM.dealloc(ptr, layout) }
    }

    #[inline]
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: the caller supplies a live allocation, its layout and a valid new size.
        let pointer = unsafe { PLATFORM.realloc(ptr, layout, new_size) };
        if pointer.is_null() {
            return failed();
        }
        pointer
    }
}

/// The grant exchange, the read of the count, or the change of the kernel limit failed.
const EXIT_GRANT: i32 = 74;

/// Jemalloc's `base` allocator maps blocks in 2 MiB huge-page multiples (`base.c:46-47`).
const HUGEPAGE_BYTES: usize = 2 << 20;

/// Largest `b0` block jemalloc can already hold before [`install`] when `VmData` is below 12 MiB.
const INITIAL_BASE_BLOCK: usize = 4 << 20;

/// Upper bound on jemalloc's next `b0` block plus its 2 MiB alignment over-map (`base.c:258-289`).
const fn next_base_reserve(last_block: usize) -> usize {
    let quarter = last_block / 4;
    let step = if quarter > HUGEPAGE_BYTES { quarter } else { HUGEPAGE_BYTES };
    let with_align = last_block.saturating_add(step).saturating_add(HUGEPAGE_BYTES);
    match with_align.checked_next_multiple_of(GRANT_BYTES) {
        Some(rounded) => rounded,
        None => usize::MAX,
    }
}

const fn initial_base_block(data: usize) -> usize {
    if data < 12 << 20 { INITIAL_BASE_BLOCK } else { (data / 4).saturating_add(INITIAL_BASE_BLOCK) }
}

#[expect(
    clippy::disallowed_types,
    reason = "standalone largest observed unhooked jemalloc base block, updated under GRANT"
)]
static BASE_BLOCK: AtomicUsize = AtomicUsize::new(INITIAL_BASE_BLOCK);

#[expect(
    clippy::disallowed_types,
    reason = "standalone writable data baseline at arm, updated under GRANT"
)]
static BASELINE_BYTES: AtomicUsize = AtomicUsize::new(0);

#[expect(
    clippy::disallowed_types,
    reason = "standalone high-water writable data bytes updated under GRANT"
)]
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

fn record_peak(bytes: usize) {
    // reason: tracks high-water writable data bytes across allocations.
    let _ = PEAK_BYTES.fetch_max(bytes, Ordering::Relaxed);
}

/// Mapped writable data added above the worker's frozen image in bytes, or `None` outside a
/// bounded worker.
#[must_use]
pub fn peak_bytes() -> Option<usize> {
    let current = data_bytes()?;
    // reason: reads and updates high-water writable data bytes.
    let peak = PEAK_BYTES.fetch_max(current, Ordering::Relaxed).max(current);
    // reason: reads the frozen baseline recorded when this admission armed.
    Some(peak.saturating_sub(BASELINE_BYTES.load(Ordering::Relaxed)))
}

#[expect(
    clippy::disallowed_types,
    reason = "grant socket descriptor read lock-free on allocation failure, mutated under GRANT"
)]
static GRANTS: AtomicI32 = AtomicI32::new(-1);

#[expect(
    clippy::disallowed_types,
    reason = "standalone pointer to jemalloc's default extent hooks"
)]
static DEFAULT_HOOKS: AtomicPtr<extent_hooks_t> = AtomicPtr::new(ptr::null_mut());

#[expect(clippy::disallowed_types, reason = "one number, written before other threads start")]
static ARENA: AtomicU32 = AtomicU32::new(0);

/// Has a thread allocate from the hooked arena.
struct HookedArena;

impl Begin for HookedArena {
    fn begin() {
        // reason: written before the process has a second thread.
        let mut arena: c_uint = ARENA.load(Ordering::Relaxed);
        let new = (&raw mut arena).cast::<c_void>();
        if ctl(c"thread.arena", ptr::null_mut(), ptr::null_mut(), new, size_of::<c_uint>()) != 0_i32
        {
            exit_grant();
        }
    }
}

struct Ledger {
    /// The limit the process was started with, above which its own can never rise.
    hard_bytes: Option<u64>,
    floor_bytes: usize,
    frozen_image: usize,
    frozen_base_block: usize,
    tracked_bytes: usize,
    soft_bytes: usize,
    in_flight: usize,
    /// What the kernel counts beside granted memory, which the limit covers above `soft_bytes`.
    apart: usize,
    grew: bool,
    /// Whether the threads' arena keeps what the process frees. It does while the floor covers
    /// the process: those bytes are granted to it whether it uses them or not.
    keeps_freed: bool,
    /// What the process maps beside its charged bytes, or zero until [`account`] states it.
    fixed_bytes: usize,
    charged_bytes: usize,
}

/// Serializes the ledger and what the kernel holds against it.
static GRANT: Lock<Ledger> = Lock::new(Ledger {
    hard_bytes: None,
    floor_bytes: 0,
    frozen_image: 0,
    frozen_base_block: INITIAL_BASE_BLOCK,
    tracked_bytes: 0,
    soft_bytes: 0,
    in_flight: 0,
    apart: 0,
    grew: false,
    keeps_freed: false,
    fixed_bytes: 0,
    charged_bytes: 0,
});

/// Serializes blocking exchanges over the grant socket outside [`GRANT`], so covered charges and
/// records never wait for the pool.
static SOCKET: Lock<()> = Lock::new(());

fn ledger() -> Guard<'static, Ledger> {
    let Some(guard) = lock::take(&GRANT) else { exit_grant() };
    guard
}

fn socket_lock() -> Guard<'static, ()> {
    let Some(guard) = lock::take(&SOCKET) else { exit_grant() };
    guard
}

enum Plan {
    Inactive,
    Refused,
    Done(usize),
    GiveBack(usize),
    Up { fd: std::os::fd::RawFd, needed: usize, target: usize, count: usize },
    Down { fd: std::os::fd::RawFd, target: usize },
}

impl Ledger {
    fn arm_floor(&mut self, current: usize) -> io::Result<()> {
        self.apply_limit(self.floor_bytes)?;
        self.tracked_bytes = current;
        self.grew = false;
        let kept = decay_after(-1);
        if kept != 0_i32 {
            return Err(Error::from_raw_os_error(kept));
        }
        self.keeps_freed = true;
        // reason: each admission records the frozen baseline before measuring growth.
        BASELINE_BYTES.store(current, Ordering::Relaxed);
        // reason: each admission starts its own high-water mark from the frozen baseline.
        PEAK_BYTES.store(current, Ordering::Relaxed);
        Ok(())
    }

    fn apply_limit(&mut self, soft: usize) -> io::Result<()> {
        let limit = soft.saturating_add(self.apart);
        let current = Some(u64::try_from(limit).map_err(|_overflow| io::ErrorKind::InvalidInput)?);
        let maximum = self.hard_bytes;
        process::setrlimit(Resource::Data, Rlimit { current, maximum })?;
        self.soft_bytes = soft;
        Ok(())
    }

    /// The process's memory by the kernel's count.
    fn count(&self) -> io::Result<usize> {
        let counted =
            shukuzo_platform::memory::counted_bytes().ok_or(io::ErrorKind::InvalidData)?;
        Ok(counted.saturating_sub(self.apart))
    }

    fn plan<F: FnOnce(&Self, usize) -> usize>(&self, want: F) -> Plan {
        // reason: reads the grant socket while serialized under `GRANT`.
        let grants_fd = GRANTS.load(Ordering::Acquire);
        if grants_fd < 0_i32 {
            return Plan::Inactive;
        }
        let Ok(count) = self.count() else { exit_grant() };
        record_peak(count);
        let effective = if self.in_flight == 0 { count } else { count.max(self.tracked_bytes) };
        let want = want(self, effective);
        let current = self.soft_bytes;
        let accounted = self.accounted(self.charged_bytes);
        // Any jemalloc `base` mapping runs under `RLIMIT_DATA`, so `count > current` can only come
        // from an external mapping (such as `MAP_FIXED` over `PROT_NONE`), never a `base` block.
        if count <= current {
            observe_base_rise(count, self.tracked_bytes);
        }
        let Some(sum) = effective.checked_add(want) else { return Plan::Refused };
        let Some(head) = head_bytes(effective) else { return Plan::Refused };
        let reserve = if want == 0 { 0 } else { reserve_bytes() };
        let Some(minimum) = sum.checked_add(reserve) else { return Plan::Refused };
        let floor = self.floor_bytes;
        if current >= minimum && (want != 0 || current == floor) {
            return Plan::Done(count);
        }
        let Some(min_rounded) = minimum.checked_next_multiple_of(GRANT_BYTES) else {
            return Plan::Refused;
        };
        // Charged bytes may not be mapped yet, so they stay granted beside what is.
        let kept = sum.max(accounted);
        let Some(wanted) = kept
            .checked_next_multiple_of(GRANT_BYTES)
            .and_then(|rounded| rounded.checked_add(head))
        else {
            return Plan::Refused;
        };
        let needed = min_rounded.max(floor);
        let target = wanted.max(floor);
        if current < needed {
            if self.keeps_freed {
                Plan::GiveBack(count)
            } else {
                Plan::Up { fd: grants_fd, needed, target, count }
            }
        } else if current > target
            && current >= kept.saturating_add(head.saturating_mul(2))
            && self.in_flight == 0
        {
            Plan::Down { fd: grants_fd, target }
        } else {
            Plan::Done(count)
        }
    }

    /// The writable data that `charged` bytes and everything beside them may map.
    const fn accounted(&self, charged: usize) -> usize {
        self.fixed_bytes.saturating_add(mapped_bytes(charged))
    }

    /// The bytes to grant above `count` mapped ones for a charge of `bytes`. Data mapped beyond
    /// the account pays for the growth again, so the charge is covered on top of it.
    fn missing(&self, count: usize, bytes: usize) -> usize {
        let accounted = self.accounted(bytes);
        let growth = accounted.saturating_sub(self.accounted(self.charged_bytes));
        accounted.saturating_sub(count).max(growth)
    }

    /// Whether a charge of `bytes` needs no exchange: no grant bounds the process, or the limit
    /// covers it by the last observed count. That count misses a `base` block mapped since, so a
    /// second reserve stands for it.
    fn covers(&self, bytes: usize) -> bool {
        // reason: reads the grant socket while serialized under `GRANT`.
        if GRANTS.load(Ordering::Acquire) < 0_i32 {
            return true;
        }
        let count = self.tracked_bytes;
        let ahead = reserve_bytes().saturating_mul(2);
        count.saturating_add(self.missing(count, bytes)).saturating_add(ahead) <= self.soft_bytes
    }

    fn cover_charged(&mut self, bytes: usize) -> bool {
        if self.covers(bytes) {
            self.charged_bytes = self.charged_bytes.max(bytes);
            return true;
        }
        false
    }

    fn update_tracked(&mut self, count: usize, added: usize) {
        let base = if self.in_flight == 0 { count } else { self.tracked_bytes.max(count) };
        self.tracked_bytes = base.saturating_add(added);
    }

    fn leave_apart(&mut self, apart: usize) -> io::Result<()> {
        let previous = core::mem::replace(&mut self.apart, apart);
        let applied = self.apply_limit(self.soft_bytes);
        if applied.is_err() {
            self.apart = previous;
        }
        applied
    }
}

enum Settlement {
    Inactive(Guard<'static, Ledger>),
    Refused,
    Ready { lock: Guard<'static, Ledger>, count: usize },
}

fn settle_with<F: Fn(&Ledger, usize) -> usize>(
    socket: &mut Option<Guard<'static, ()>>,
    want: F,
    up_op: Option<u8>,
) -> Settlement {
    // Bound: each exchange moves `soft_bytes` toward `needed`/`target` until `Plan::Done`.
    loop {
        let mut lock = ledger();
        match lock.plan(&want) {
            Plan::Inactive => return Settlement::Inactive(lock),
            Plan::Refused => return Settlement::Refused,
            Plan::Done(count) => {
                lock.update_tracked(count, 0);
                return Settlement::Ready { lock, count };
            }
            Plan::GiveBack(count) => {
                lock.update_tracked(count, 0);
                lock.keeps_freed = false;
                drop(lock);
                if decay_after(0) != 0_i32 {
                    exit_grant();
                }
            }
            Plan::Up { fd, needed, target, count } => {
                // Record the already-mapped count before raising `soft_bytes` so a `MAP_FIXED`
                // jump above the old limit is not misattributed to a jemalloc `base` block on retry.
                lock.update_tracked(count, 0);
                let Some(op) = up_op else { return Settlement::Ready { lock, count } };
                drop(lock);
                if socket.is_none() {
                    *socket = Some(socket_lock());
                    continue;
                }
                // SAFETY: `SOCKET` serializes with `freeze`, so `fd` remains open during `exchange`.
                let grants = unsafe { BorrowedFd::borrow_raw(fd) };
                let Some(granted) = exchange(grants, op, needed, target) else { exit_grant() };
                if granted == 0 {
                    return Settlement::Refused;
                }
                let mut raised = ledger();
                if raised.apply_limit(granted).is_err() {
                    exit_grant();
                }
                raised.grew = true;
            }
            Plan::Down { fd, target } => {
                if socket.is_none() {
                    drop(lock);
                    *socket = Some(socket_lock());
                    continue;
                }
                if lock.apply_limit(target).is_err() {
                    exit_grant();
                }
                drop(lock);
                // SAFETY: `SOCKET` serializes with `freeze`, so `fd` remains open during `exchange`.
                let grants = unsafe { BorrowedFd::borrow_raw(fd) };
                if exchange(grants, OP_DOWN, target, 0).is_none() {
                    exit_grant();
                }
            }
        }
    }
}

fn settle_down_nonblocking() {
    let Some(guard) = lock::try_take(&SOCKET) else { return };
    let mut socket = Some(guard);
    drop(settle_with(&mut socket, |_, _| 0, None));
}

fn reserve_with_socket(guard: Guard<'static, ()>, bytes: usize, up_op: u8) -> bool {
    if ledger().cover_charged(bytes) {
        return true;
    }
    let mut socket = Some(guard);
    match settle_with(&mut socket, |lock, count| lock.missing(count, bytes), Some(up_op)) {
        Settlement::Refused => false,
        Settlement::Inactive(mut lock) | Settlement::Ready { mut lock, count: _ } => {
            lock.charged_bytes = lock.charged_bytes.max(bytes);
            true
        }
    }
}

struct HooksTable(
    #[expect(
        clippy::disallowed_types,
        reason = "written once while single-threaded before registering with jemalloc"
    )]
    core::cell::UnsafeCell<extent_hooks_t>,
);

// SAFETY: initialized once before registration in a single-threaded zygote, then read-only.
unsafe impl Sync for HooksTable {}

#[expect(clippy::disallowed_types, reason = "initializes the single-threaded extent hooks table")]
static WRAPPED_HOOKS: HooksTable = HooksTable(core::cell::UnsafeCell::new(extent_hooks_t {
    alloc: None,
    dalloc: None,
    destroy: None,
    commit: None,
    decommit: None,
    purge_lazy: None,
    purge_forced: None,
    split: None,
    merge: None,
}));

fn ctl(
    name: &CStr,
    old: *mut c_void,
    old_len: *mut usize,
    new: *mut c_void,
    new_len: usize,
) -> i32 {
    // SAFETY: name is a valid NUL-terminated jemalloc MIB string and output/input buffers match.
    unsafe { tikv_jemalloc_sys::mallctl(name.as_ptr(), old, old_len, new, new_len) }
}

/// Parts of the name of an arena's option.
const ARENA_PARTS: usize = 3;

/// Sets the option of the threads' arena that `name` calls by arena 0.
fn configure_arena<T>(name: &CStr, mut value: T) -> i32 {
    let mut mib = [0; ARENA_PARTS];
    let mut len = mib.len();
    // SAFETY: the name ends in a zero byte, and jemalloc writes at most `len` numbers.
    let named = unsafe {
        tikv_jemalloc_sys::mallctlnametomib(name.as_ptr(), mib.as_mut_ptr(), &raw mut len)
    };
    if named != 0_i32 {
        return named;
    }
    // reason: written before the process has a second thread.
    let Ok(arena) = usize::try_from(ARENA.load(Ordering::Relaxed)) else { return libc::EINVAL };
    mib[1] = arena;
    let new = (&raw mut value).cast::<c_void>();
    // SAFETY: jemalloc copies the value and refuses one of another size.
    unsafe {
        tikv_jemalloc_sys::mallctlbymib(
            mib.as_ptr(),
            len,
            ptr::null_mut(),
            ptr::null_mut(),
            new,
            size_of::<T>(),
        )
    }
}

/// Has the threads' arena keep what the process frees, with -1, or unmap it at once, with 0, and
/// all that it kept.
///
/// Jemalloc holds no lock over a hook that this takes.
fn decay_after(milliseconds: isize) -> i32 {
    configure_arena(c"arena.0.dirty_decay_ms", milliseconds)
}

#[cfg(feature = "testing")]
fn read_ctl_usize(name: &CStr) -> Option<usize> {
    let mut value: usize = 0;
    let mut size = size_of::<usize>();
    let status = ctl(name, (&raw mut value).cast::<c_void>(), &raw mut size, ptr::null_mut(), 0);
    if status == 0_i32 { Some(value) } else { None }
}

#[cfg(feature = "testing")]
/// Mapped jemalloc `base` bytes across all arenas (`MALLCTL_ARENAS_ALL = 4096`).
#[must_use]
pub fn base_mapped_bytes() -> Option<usize> {
    let mut epoch: u64 = 1;
    let mut size = size_of::<u64>();
    let status = ctl(
        c"epoch",
        (&raw mut epoch).cast::<c_void>(),
        &raw mut size,
        (&raw mut epoch).cast::<c_void>(),
        size_of::<u64>(),
    );
    if status != 0_i32 {
        return None;
    }
    let mapped = read_ctl_usize(c"stats.arenas.4096.mapped")?;
    let pactive = read_ctl_usize(c"stats.arenas.4096.pactive")?;
    let pdirty = read_ctl_usize(c"stats.arenas.4096.pdirty")?;
    let pmuzzy = read_ctl_usize(c"stats.arenas.4096.pmuzzy")?;
    let page = read_ctl_usize(c"arenas.page")?;
    let extents = pactive.checked_add(pdirty)?.checked_add(pmuzzy)?.checked_mul(page)?;
    mapped.checked_sub(extents)
}

/// What a thread allocated since this was made less what it freed, whoever allocated that.
#[derive(Debug)]
pub struct Balance {
    start: i64,
    thread: core::marker::PhantomData<*const ()>,
}

impl Balance {
    /// The balance of this thread, from zero. It stays with the thread that it counts for.
    #[must_use]
    pub fn of_thread() -> Self {
        let start = with_balance(|cell| cell.get().effective_bytes());
        Self { start, thread: core::marker::PhantomData }
    }

    #[must_use]
    pub fn bytes(&self) -> i64 {
        with_balance(|cell| cell.get().effective_bytes()).wrapping_sub(self.start)
    }
}

/// Runs `work` without counting its net allocations or deallocations against [`Balance`].
///
/// Any allocation created inside `work` must stay outside per-call accounting (for example in a
/// shared cache) or be freed before `work` returns, so later drops outside this scope do not drive
/// [`Balance::bytes`] negative.
pub fn balance_exclude<T, F: FnOnce() -> T>(work: F) -> T {
    let _exclude_guard = ExcludeGuard::enter();
    work()
}

/// Runs `work` with per-thread [`Balance`] accounting temporarily re-enabled inside a surrounding
/// [`balance_exclude`] scope.
pub fn balance_include<T, F: FnOnce() -> T>(work: F) -> T {
    let _include_guard = IncludeGuard::enter();
    work()
}

#[derive(Clone, Copy)]
struct ThreadBalance {
    allocated: *const u64,
    freed: *const u64,
    excluded: i64,
    excluding: usize,
    entered: i64,
}

impl ThreadBalance {
    fn raw_bytes(&self) -> i64 {
        // SAFETY: jemalloc keeps the count as long as the thread, which alone changes it.
        let allocated = unsafe { self.allocated.read_volatile() };
        // SAFETY: as above.
        let freed = unsafe { self.freed.read_volatile() };
        allocated.wrapping_sub(freed).cast_signed()
    }

    fn effective_bytes(&self) -> i64 {
        let current = if self.excluding == 0 { self.raw_bytes() } else { self.entered };
        current.wrapping_sub(self.excluded)
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "caches the one-time pthread key for lock-free thread-balance reads"
)]
static BALANCE_KEY: AtomicUsize = AtomicUsize::new(0);

static BALANCE_KEY_INIT: Lock<Option<libc::pthread_key_t>> = Lock::new(None);

fn balance_key() -> libc::pthread_key_t {
    // reason: synchronizes with the Release store after `pthread_key_create`.
    let cached = BALANCE_KEY.load(Ordering::Acquire);
    if cached != 0 {
        return libc::pthread_key_t::try_from(cached - 1).expect("cached key fits pthread_key_t");
    }
    let Some(mut guard) = lock::take(&BALANCE_KEY_INIT) else { exit_grant() };
    if let Some(key) = *guard {
        return key;
    }
    let mut key: libc::pthread_key_t = 0;
    // SAFETY: `key` is a valid out-pointer and `drop_thread_balance` matches the Box stored under it.
    let created = unsafe { libc::pthread_key_create(&raw mut key, Some(drop_thread_balance)) };
    assert_eq!(created, 0_i32, "pthread_key_create");
    *guard = Some(key);
    let stored = usize::try_from(key).expect("pthread key fits inside usize") + 1;
    // reason: publishes the created key to lock-free readers.
    BALANCE_KEY.store(stored, Ordering::Release);
    key
}

/// Frees a thread's balance state when the thread exits.
///
/// # Safety
///
/// `raw` is either null or a pointer produced by `Box::into_raw` in [`with_balance`] for a thread
/// that is exiting and will not access it again.
#[expect(
    clippy::disallowed_types,
    reason = "frees the Copy thread-local balance cell when its thread exits"
)]
unsafe extern "C" fn drop_thread_balance(raw: *mut c_void) {
    if !raw.is_null() {
        // SAFETY: `raw` was produced by `Box::into_raw` in `with_balance` and is freed once here.
        drop(unsafe { Box::from_raw(raw.cast::<core::cell::Cell<ThreadBalance>>()) });
    }
}

#[expect(
    clippy::disallowed_types,
    reason = "Copy thread-local counters read and updated only by their own thread"
)]
fn with_balance<T, F: FnOnce(&core::cell::Cell<ThreadBalance>) -> T>(visit: F) -> T {
    let key = balance_key();
    // SAFETY: `key` was created by `pthread_key_create` and never deleted.
    let existing = unsafe { libc::pthread_getspecific(key) };
    let pointer = if existing.is_null() {
        let state = ThreadBalance {
            allocated: thread_count(c"thread.allocatedp"),
            freed: thread_count(c"thread.deallocatedp"),
            excluded: 0,
            excluding: 0,
            entered: 0,
        };
        let boxed = Box::into_raw(Box::new(core::cell::Cell::new(state)));
        // SAFETY: `key` is valid and `boxed` is owned by this thread until `drop_thread_balance`.
        let status = unsafe { libc::pthread_setspecific(key, boxed.cast::<c_void>()) };
        assert_eq!(status, 0_i32, "pthread_setspecific");
        boxed
    } else {
        existing.cast::<core::cell::Cell<ThreadBalance>>()
    };
    // SAFETY: `pointer` belongs solely to this thread and remains valid until thread exit.
    visit(unsafe { &*pointer })
}

#[expect(
    clippy::disallowed_types,
    reason = "Copy thread-local counters read and updated only by their own thread"
)]
fn try_with_balance<T, F: FnOnce(&core::cell::Cell<ThreadBalance>) -> T>(visit: F) -> Option<T> {
    // reason: synchronizes with the Release store after `pthread_key_create`.
    let cached = BALANCE_KEY.load(Ordering::Acquire);
    if cached == 0 {
        return None;
    }
    let key = libc::pthread_key_t::try_from(cached - 1).expect("cached key fits pthread_key_t");
    // SAFETY: `key` was created by `pthread_key_create` and never deleted.
    let existing = unsafe { libc::pthread_getspecific(key) };
    if existing.is_null() {
        return None;
    }
    // SAFETY: `existing` belongs solely to this thread and remains valid until thread exit.
    Some(visit(unsafe { &*existing.cast::<core::cell::Cell<ThreadBalance>>() }))
}

#[clippy::has_significant_drop]
struct ExcludeGuard(bool);

impl ExcludeGuard {
    fn enter() -> Self {
        let active = try_with_balance(|cell| {
            let mut state = cell.get();
            if state.excluding == 0 {
                state.entered = state.raw_bytes();
            }
            state.excluding += 1;
            cell.set(state);
        })
        .is_some();
        Self(active)
    }
}

impl Drop for ExcludeGuard {
    fn drop(&mut self) {
        if self.0 {
            with_balance(|cell| {
                let mut state = cell.get();
                state.excluding -= 1;
                if state.excluding == 0 {
                    let delta = state.raw_bytes().wrapping_sub(state.entered);
                    state.excluded = state.excluded.wrapping_add(delta);
                }
                cell.set(state);
            });
        }
    }
}

#[clippy::has_significant_drop]
struct IncludeGuard(usize);

impl IncludeGuard {
    fn enter() -> Self {
        let depth = try_with_balance(|cell| {
            let mut state = cell.get();
            let depth = state.excluding;
            if depth > 0 {
                let current = state.raw_bytes();
                state.excluded = state.excluded.wrapping_add(current.wrapping_sub(state.entered));
                state.excluding = 0;
                cell.set(state);
            }
            depth
        })
        .unwrap_or(0);
        Self(depth)
    }
}

impl Drop for IncludeGuard {
    fn drop(&mut self) {
        if self.0 > 0 {
            with_balance(|cell| {
                let mut state = cell.get();
                state.excluding = self.0;
                state.entered = state.raw_bytes();
                cell.set(state);
            });
        }
    }
}

/// Where jemalloc keeps the count `name` of this thread.
fn thread_count(name: &CStr) -> *const u64 {
    let mut count = ptr::null::<u64>();
    let mut size = size_of::<*const u64>();
    let output = (&raw mut count).cast::<c_void>();
    assert_eq!(ctl(name, output, &raw mut size, ptr::null_mut(), 0), 0_i32, "jemalloc counts");
    count
}

/// This process's memory by the kernel's count, or `None` where no grant bounds it.
#[must_use]
pub fn data_bytes() -> Option<usize> {
    // reason: synchronizes with the descriptor published at install or arm.
    if GRANTS.load(Ordering::Acquire) < 0_i32 {
        return None;
    }
    ledger().count().ok()
}

/// The memory granted to this process, by the limit that the kernel holds.
#[cfg(feature = "testing")]
pub fn limit_bytes() -> usize {
    let limit =
        process::getrlimit(Resource::Data).current.expect("the allocator bounds this process");
    usize::try_from(limit).expect("the limit fits memory") - ledger().apart
}

/// The memory this process had when it was frozen.
#[cfg(feature = "testing")]
pub fn image_bytes() -> usize {
    ledger().frozen_image
}

/// Puts `hooks` on the arena that every thread allocates from.
///
/// On macOS jemalloc allocates a thread's own state from arena 0, and looks for that state again
/// before it calls a hook: a hooked arena 0 would allocate it without end. So the threads get an
/// arena of their own there. It is made without the hooks, because jemalloc asks those that an
/// arena is made with for its `base` blocks too, and holds locks then.
fn hook_extents(hooks: *mut extent_hooks_t) -> i32 {
    if HookedArena::begin_threads() {
        let mut arena: c_uint = 0;
        let mut len = size_of::<c_uint>();
        let old = (&raw mut arena).cast::<c_void>();
        let created = ctl(c"arenas.create", old, &raw mut len, ptr::null_mut(), 0);
        if created != 0_i32 {
            return created;
        }
        // reason: written before the process has a second thread.
        ARENA.store(arena, Ordering::Relaxed);
        HookedArena::begin();
    }
    configure_arena(c"arena.0.extent_hooks", hooks)
}

/// Wrap the threads' arena and bound the process to `floor` bytes, before loading a declaration or
/// spawning serving threads.
pub fn install(grants: UnixStream, floor: usize) -> io::Result<()> {
    let mut default: Option<ptr::NonNull<extent_hooks_t>> = None;
    let mut len = size_of::<Option<ptr::NonNull<extent_hooks_t>>>();
    let status = ctl(
        c"arena.0.extent_hooks",
        (&raw mut default).cast::<c_void>(),
        &raw mut len,
        ptr::null_mut(),
        0,
    );
    if status != 0_i32 {
        return Err(Error::from_raw_os_error(status));
    }
    if len != size_of::<Option<ptr::NonNull<extent_hooks_t>>>() {
        return Err(Error::from_raw_os_error(libc::EFAULT));
    }
    let Some(default) = default else { return Err(Error::from_raw_os_error(libc::EFAULT)) };
    // reason: publishes the default hooks pointer before registration.
    DEFAULT_HOOKS.store(default.as_ptr(), Ordering::Release);
    // SAFETY: `default` is non-null and points to jemalloc's static `extent_hooks_t` table.
    let mut table = unsafe { default.read() };
    table.alloc = Some(extent_alloc);
    table.dalloc = Some(extent_dalloc);
    let slot = WRAPPED_HOOKS.0.get();
    // SAFETY: single-threaded setup initializes WRAPPED_HOOKS before jemalloc reads it.
    unsafe { *slot = table };
    let installed = hook_extents(slot);
    if installed != 0_i32 {
        return Err(Error::from_raw_os_error(installed));
    }
    let mut lock = ledger();
    lock.apart = shukuzo_platform::memory::open_count()?;
    lock.hard_bytes = process::getrlimit(Resource::Data).maximum;
    lock.floor_bytes = floor;
    lock.apply_limit(floor)?;
    let current = lock.count()?;
    lock.tracked_bytes = current;
    let initial_base = initial_base_block(current);
    lock.frozen_image = 0;
    lock.frozen_base_block = initial_base;
    lock.grew = false;
    // reason: publishes the initial base-block bound before enabling grants.
    BASE_BLOCK.store(initial_base, Ordering::Release);
    // reason: publishes the socket after setting the floor and tracking state.
    GRANTS.store(grants.into_raw_fd(), Ordering::Release);
    Ok(())
}

/// Arm a newly admitted worker after fork.
pub fn arm(grants: UnixStream) -> io::Result<()> {
    let mut lock = ledger();
    let _ = shukuzo_platform::memory::open_count()?;
    if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE {
        // The child lacks some address space of its parent, so its own image states what is apart.
        lock.apart = 0;
        lock.apart = lock.count()?.saturating_sub(lock.frozen_image);
    }
    let current = lock.count()?;
    lock.arm_floor(current)?;
    // reason: publishes the socket after setting the floor and tracking state.
    GRANTS.store(grants.into_raw_fd(), Ordering::Release);
    Ok(())
}

fn flush_and_purge() -> i32 {
    let flush = ctl(c"thread.tcache.flush", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0);
    if flush != 0_i32 {
        return flush;
    }
    // Arena 4096 stands for all of them.
    ctl(c"arena.4096.purge", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0)
}

/// Flushes thread cache and purges every arena, lowering `RLIMIT_DATA` back to the frozen image
/// when writable data and base-block bounds match the frozen baseline.
#[must_use]
pub fn reset_to_frozen() -> bool {
    // reason: verifies an armed worker grant socket is active before resetting.
    if GRANTS.load(Ordering::Acquire) < 0_i32 {
        return false;
    }
    if flush_and_purge() != 0_i32 {
        return false;
    }
    let mut lock = ledger();
    // reason: synchronizes with the largest base block published under the grant mutex.
    let base = BASE_BLOCK.load(Ordering::Acquire);
    let unready = lock.frozen_image == 0 || lock.in_flight != 0;
    let expanded =
        lock.grew || lock.soft_bytes > lock.floor_bytes || base != lock.frozen_base_block;
    if unready || expanded {
        return false;
    }
    let Ok(current) = lock.count() else { return false };
    let frozen = lock.frozen_image;
    if current > frozen {
        return false;
    }
    if lock.apply_limit(frozen).is_err() {
        return false;
    }
    lock.tracked_bytes = current;
    true
}

/// Raises `RLIMIT_DATA` soft back to `floor_bytes` and resets `PEAK_BYTES` for the next call.
pub fn rearm() -> io::Result<()> {
    let mut lock = ledger();
    let current = lock.count()?;
    lock.arm_floor(current)
}

/// Flush the declaration's arena and measure its frozen image before fork.
pub fn freeze() -> io::Result<usize> {
    let purge = flush_and_purge();
    if purge != 0_i32 {
        return Err(Error::from_raw_os_error(purge));
    }
    let _socket_guard = socket_lock();
    let mut lock = ledger();
    let image = lock.count()?;
    // reason: stops using the socket before forking.
    let grants = GRANTS.swap(-1, Ordering::AcqRel);
    if grants >= 0_i32 {
        // SAFETY: install or arm transferred ownership of the descriptor to this process.
        drop(unsafe { OwnedFd::from_raw_fd(grants) });
    }
    shukuzo_platform::memory::close_count();
    let Some(floor) = image.checked_add(lock.floor_bytes) else {
        return Err(Error::from(io::ErrorKind::InvalidInput));
    };
    lock.frozen_image = image;
    // reason: captures the largest base block observed up to freeze under `GRANT`.
    lock.frozen_base_block = BASE_BLOCK.load(Ordering::Acquire);
    lock.floor_bytes = floor;
    lock.tracked_bytes = image;
    lock.grew = false;
    // macOS fork handlers allocate inside the child under the inherited limit before `arm` runs.
    let limit = if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE { floor } else { image };
    lock.apply_limit(limit)?;
    Ok(image)
}

fn exit_grant() -> ! {
    // SAFETY: _exit ends the process immediately without allocating.
    unsafe { libc::_exit(EXIT_GRANT) }
}

/// Sends one complete grant request without allocating.
fn send_message(socket: BorrowedFd<'_>, op: u8, first: usize, second: usize) -> Option<()> {
    let mut message = [0; MESSAGE_BYTES];
    let [operation, limits @ ..] = &mut message;
    *operation = op;
    let [minimum, target] = limits
        .as_chunks_mut::<REPLY_BYTES>()
        .0
        .first_chunk_mut::<2>()
        .expect("each request contains two limits");
    *minimum = u64::try_from(first).ok()?.to_le_bytes();
    *target = u64::try_from(second).ok()?.to_le_bytes();
    let mut sent = 0;
    // Bound: each successful send advances the offset until all 17 bytes are sent.
    while sent < MESSAGE_BYTES {
        let slice = message.get(sent..)?;
        let written =
            rustix::io::retry_on_intr(|| net::send(socket, slice, SendFlags::empty())).ok()?;
        if written == 0 {
            return None;
        }
        sent += written;
    }
    Some(())
}

fn exchange(socket: BorrowedFd<'_>, op: u8, first: usize, second: usize) -> Option<usize> {
    send_message(socket, op, first, second)?;
    let mut reply = [0_u8; REPLY_BYTES];
    let mut received = 0;
    // Bound: each successful recv advances the offset until all 8 reply bytes arrive.
    while received < REPLY_BYTES {
        let slice = reply.get_mut(received..)?;
        let (read, _) =
            rustix::io::retry_on_intr(|| net::recv(socket, &mut *slice, RecvFlags::empty()))
                .ok()?;
        if read == 0 {
            return None;
        }
        received += read;
    }
    usize::try_from(u64::from_le_bytes(reply)).ok()
}

/// Lands a reservation on every exit path, keeping `Apart` in sync with `GRANT`.
#[clippy::has_significant_drop]
struct Land<'apart> {
    apart: &'apart Apart,
    after: After,
}

impl Drop for Land<'_> {
    fn drop(&mut self) {
        self.apart.land(self.after);
    }
}

/// Reserve `mapping` up front, returning `None` if refused, and hold the grant across `attempt`.
///
/// Unhooked mappings created during `attempt` (such as fixed thread stacks) stay inside
/// `tracked_bytes` instead of inflating `BASE_BLOCK` or failing with `EAGAIN`.
pub fn try_granted<T, E, F: FnOnce() -> Result<T, E>>(
    mapping: &Mapping<'_>,
    attempt: F,
) -> Option<Result<T, E>> {
    let own = Apart::default();
    let (bytes, rest, thing) = match *mapping {
        Mapping::Memory(bytes) => (bytes, 0, &own),
        Mapping::File { bytes, apart } => (0, bytes.next_multiple_of(param::page_size()), apart),
        Mapping::Reserved { bytes, rest, apart } => {
            (bytes, if shukuzo_platform::memory::COUNTS_ADDRESS_SPACE { rest } else { 0 }, apart)
        }
    };
    let mut socket = None;
    match settle_with(&mut socket, |_, _| bytes, Some(OP_UP)) {
        Settlement::Refused => return None,
        Settlement::Inactive(mut lock) => thing.take_off(&mut lock),
        Settlement::Ready { mut lock, count } => {
            thing.hold(&mut lock, rest).ok()?;
            lock.update_tracked(count, bytes);
            thing.take_off(&mut lock);
        }
    }
    drop(socket);
    let mut guard = Land { apart: thing, after: After::End };
    let outcome = attempt();
    if outcome.is_ok() && shukuzo_platform::memory::COUNTS_ADDRESS_SPACE {
        guard.after = After::Stand;
    }
    drop(guard);
    Some(outcome)
}

fn observe_base_rise(count: usize, expected: usize) {
    let rise = count.saturating_sub(expected);
    if rise >= HUGEPAGE_BYTES {
        // reason: publishes the largest unhooked jemalloc base block while holding `GRANT`.
        let _ = BASE_BLOCK.fetch_max(rise, Ordering::Release);
    }
}

/// Reconcile the kernel data limit with current mappings and release unused headroom.
pub fn settle() -> bool {
    let mut socket = None;
    !matches!(settle_with(&mut socket, |_, _| 0, Some(OP_UP)), Settlement::Refused)
}

/// Starts accounting for charged bytes beside the `fixed` ones the process maps whatever it
/// serves: its image, thread stacks and base heap.
pub fn account(fixed: usize) {
    ledger().fixed_bytes = fixed;
}

/// Grants the memory that `bytes` charged in total may map, before any of it is allocated.
///
/// Returns `false` and changes nothing when the pool refuses. Bytes the grant already covers cost
/// no exchange, and an `OP_UP` exchange releases `GRANT` while waiting on the parent.
#[must_use]
pub fn reserve(bytes: usize) -> bool {
    if ledger().cover_charged(bytes) {
        return true;
    }
    reserve_with_socket(socket_lock(), bytes, OP_UP)
}

/// Like [`reserve`], taking already-granted headroom first and otherwise asking the pool for
/// immediately free bytes via [`OP_TRY_UP`] without waiting on the pool or preempting SQL workers.
#[must_use]
pub fn reserve_free(bytes: usize) -> bool {
    if ledger().cover_charged(bytes) {
        return true;
    }
    let Some(socket) = lock::try_take(&SOCKET) else { return false };
    reserve_with_socket(socket, bytes, OP_TRY_UP)
}

/// Records the charged total after a release, or after an allocation that already grew, and
/// returns grant headroom that no charge needs any more without blocking on an in-flight `OP_UP`.
pub fn record(bytes: usize) {
    let shrink = {
        let mut lock = ledger();
        lock.charged_bytes = bytes;
        let kept = lock.accounted(bytes).max(lock.tracked_bytes);
        lock.in_flight == 0
            && head_bytes(kept)
                .is_some_and(|head| lock.soft_bytes >= kept.saturating_add(head.saturating_mul(2)))
    };
    if shrink {
        settle_down_nonblocking();
    }
}

/// Extent allocation hook settling and accounting every mapping it forwards.
///
/// # Safety
///
/// Called only by jemalloc with valid non-null `zero` and `commit` pointers after
/// [`install`] has published `DEFAULT_HOOKS`.
unsafe extern "C" fn extent_alloc(
    _hooks: *mut extent_hooks_t,
    new_addr: *mut c_void,
    size: usize,
    alignment: usize,
    zero: *mut bool,
    commit: *mut bool,
    arena_ind: c_uint,
) -> *mut c_void {
    // reason: default hooks pointer was published before registration.
    let default = DEFAULT_HOOKS.load(Ordering::Acquire);
    // SAFETY: jemalloc's default extent_hooks_t lives for the process lifetime.
    let Some(alloc_fn) = (unsafe { (*default).alloc }) else { return ptr::null_mut() };
    let extra = if new_addr.is_null() { alignment.saturating_sub(param::page_size()) } else { 0 };
    let Some(want) = size.checked_add(extra) else { return ptr::null_mut() };
    let mut socket = None;
    let (mut lock, count) = match settle_with(&mut socket, |_, _| want, Some(OP_UP)) {
        Settlement::Refused => return ptr::null_mut(),
        Settlement::Inactive(lock) => (lock, None),
        Settlement::Ready { lock, count } => (lock, Some(count)),
    };
    // SAFETY: forwards jemalloc's extent allocation request to its default hook.
    let mapped = unsafe { alloc_fn(default, new_addr, size, alignment, zero, commit, arena_ind) };
    let Some(count) = count else { return mapped };
    let added = if mapped.is_null() { 0 } else { size };
    if added > 0 {
        record_peak(count.saturating_add(added));
        lock.update_tracked(count, added);
    }
    drop(lock);
    if mapped.is_null() && socket.is_some() {
        drop(settle_with(&mut socket, |_, _| 0, None));
    }
    mapped
}

/// Extent deallocation hook settling after unmapping.
///
/// # Safety
///
/// Called only by jemalloc with an extent previously returned by [`extent_alloc`]
/// after [`install`] has published `DEFAULT_HOOKS`.
unsafe extern "C" fn extent_dalloc(
    _hooks: *mut extent_hooks_t,
    addr: *mut c_void,
    size: usize,
    committed: bool,
    arena_ind: c_uint,
) -> bool {
    // reason: default hooks pointer was published before registration.
    let default = DEFAULT_HOOKS.load(Ordering::Acquire);
    // SAFETY: jemalloc's default extent_hooks_t lives for the process lifetime.
    let Some(dalloc_fn) = (unsafe { (*default).dalloc }) else { return true };
    let need_settle = {
        let mut lock = ledger();
        // SAFETY: forwards jemalloc's extent deallocation request to its default hook.
        let opted_out = unsafe { dalloc_fn(default, addr, size, committed, arena_ind) };
        if opted_out {
            return true;
        }
        lock.tracked_bytes = lock.tracked_bytes.saturating_sub(size);
        match lock.plan(|_, _| 0) {
            Plan::Done(count) => {
                lock.update_tracked(count, 0);
                false
            }
            Plan::Down { fd: _, target: _ } => true,
            Plan::Inactive
            | Plan::Refused
            | Plan::GiveBack(_)
            | Plan::Up { fd: _, needed: _, target: _, count: _ } => false,
        }
    };
    if need_settle {
        settle_down_nonblocking();
    }
    false
}
