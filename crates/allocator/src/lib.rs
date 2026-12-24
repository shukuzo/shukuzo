//! The global allocator Shukuzo uses on each platform.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entries 1 and 7: implement GlobalAlloc, wrap jemalloc extent hooks, export malloc_conf and exit on failure"
)]

use core::alloc::{GlobalAlloc, Layout};
#[cfg(target_os = "linux")]
use core::ffi::{CStr, c_uint, c_void};
use core::ptr;
#[cfg(target_os = "linux")]
use core::sync::atomic::{AtomicI32, AtomicPtr, AtomicUsize, Ordering};
#[cfg(not(target_os = "linux"))]
use std::alloc::System;
#[cfg(target_os = "linux")]
use std::io::{self, Error};
#[cfg(target_os = "linux")]
use std::os::fd::{BorrowedFd, FromRawFd as _, IntoRawFd as _, OwnedFd};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

#[cfg(target_os = "linux")]
use rustix::fs::{self, Mode, OFlags};
#[cfg(target_os = "linux")]
use rustix::net::{self, RecvFlags, SendFlags};
#[cfg(target_os = "linux")]
use rustix::param;
#[cfg(target_os = "linux")]
use rustix::process::{self, Resource, Rlimit};
#[cfg(target_os = "linux")]
use tikv_jemalloc_sys::extent_hooks_t;

#[cfg(target_os = "linux")]
use tikv_jemallocator::Jemalloc;

#[cfg(target_os = "linux")]
#[unsafe(export_name = "malloc_conf")]
static MALLOC_CONF: Option<&u8> = b"background_thread:true,thp:never\0".first();

#[cfg(target_os = "linux")]
const PLATFORM: Jemalloc = Jemalloc;
#[cfg(not(target_os = "linux"))]
const PLATFORM: System = System;

/// Exit status reserved for a worker whose allocation failed.
pub const EXIT_ALLOCATION: i32 = 75;

/// Step to which soft writable memory limits round up.
pub const GRANT_BYTES: usize = 2 << 20;

/// Minimum headroom kept above the kernel's data count for unhooked mappings.
pub const HEAD_BYTES: usize = 32 << 20;

/// Denominator for proportional headroom (`count / 128`) above [`HEAD_BYTES`].
pub const HEAD_DIVISOR: usize = 128;

/// Reserve kept above `count + want` for jemalloc's next unhooked `base` block and alignment.
#[cfg(target_os = "linux")]
#[must_use]
pub fn reserve_bytes() -> usize {
    // reason: synchronizes with the largest base block published under the grant mutex.
    next_base_reserve(BASE_BLOCK.load(Ordering::Acquire))
}

/// Upper bound on [`reserve_bytes`] after jemalloc maps `base_growth` additional `base` bytes.
#[cfg(all(target_os = "linux", feature = "testing"))]
#[must_use]
pub const fn base_reserve_bound(before: usize, base_growth: usize) -> usize {
    if base_growth == 0 {
        return before;
    }
    let bound = next_base_reserve(base_growth.saturating_add(HUGEPAGE_BYTES));
    if bound > before { bound } else { before }
}

/// Reserve kept above `count + want` for unhooked allocator metadata.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub const fn reserve_bytes() -> usize {
    0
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

/// Grant socket operation reporting a cleanly reset worker awaiting reuse.
pub const OP_IDLE: u8 = 3;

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

#[cfg(not(target_os = "linux"))]
/// No writable data limit applies.
pub const fn settle() -> bool {
    true
}

/// What a mapping made outside the allocator takes.
#[derive(Clone, Copy)]
pub enum Mapping {
    /// Bytes of memory, which the pool grants.
    Memory(usize),
    /// Bytes of a file mapped privately and never written. The kernel counts them as data until
    /// they are read-only, but their pages stay the file's, so the pool grants nothing for them.
    File(usize),
}

#[cfg(not(target_os = "linux"))]
/// Run a mapping attempt without a kernel data account.
#[expect(clippy::unnecessary_wraps, reason = "only the Linux grant ledger can refuse an attempt")]
pub fn try_granted<T, E, F: FnOnce() -> Result<T, E>>(
    _mapping: Mapping,
    attempt: F,
) -> Option<Result<T, E>> {
    Some(attempt())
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
    cfg_select! {
        target_os = "linux" => {
            // reason: only allocation failure observes the socket outside settlement.
            if GRANTS.load(Ordering::Acquire) >= 0_i32 {
                // SAFETY: _exit takes any status and runs no cleanup that might allocate.
                unsafe { libc::_exit(EXIT_ALLOCATION) }
            }
            ptr::null_mut()
        }
        _ => ptr::null_mut(),
    }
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

#[cfg(target_os = "linux")]
/// The grant exchange, `statm` read, or kernel limit change failed.
const EXIT_GRANT: i32 = 74;

#[cfg(target_os = "linux")]
/// Stack buffer size for one `pread` of `/proc/self/statm`.
const STATM_BYTES: usize = 128;

#[cfg(target_os = "linux")]
/// Zero-based index of the `data` (`VmData + VmStk`) field in `/proc/self/statm`.
const STATM_DATA_FIELD: usize = 5;

#[cfg(target_os = "linux")]
/// Jemalloc's `base` allocator maps blocks in 2 MiB huge-page multiples (`base.c:46-47`).
const HUGEPAGE_BYTES: usize = 2 << 20;

#[cfg(target_os = "linux")]
/// Largest `b0` block jemalloc can already hold before [`install`] when `VmData` is below 12 MiB.
const INITIAL_BASE_BLOCK: usize = 4 << 20;

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
const fn initial_base_block(data: usize) -> usize {
    if data < 12 << 20 { INITIAL_BASE_BLOCK } else { (data / 4).saturating_add(INITIAL_BASE_BLOCK) }
}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone largest observed unhooked jemalloc base block, updated under GRANT"
)]
static BASE_BLOCK: AtomicUsize = AtomicUsize::new(INITIAL_BASE_BLOCK);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone writable data baseline at arm, updated under GRANT"
)]
static BASELINE_BYTES: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone high-water writable data bytes updated under GRANT"
)]
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
fn record_peak(bytes: usize) {
    // reason: tracks high-water writable data bytes across allocations.
    let _ = PEAK_BYTES.fetch_max(bytes, Ordering::Relaxed);
}

/// Mapped writable data added above the worker's frozen image in bytes, or `None` outside a
/// bounded worker.
#[cfg(target_os = "linux")]
#[must_use]
pub fn peak_bytes() -> Option<usize> {
    let current = data_bytes()?;
    // reason: reads and updates high-water writable data bytes.
    let peak = PEAK_BYTES.fetch_max(current, Ordering::Relaxed).max(current);
    // reason: reads the frozen baseline recorded when this admission armed.
    Some(peak.saturating_sub(BASELINE_BYTES.load(Ordering::Relaxed)))
}

/// Mapped writable data high-water mark in bytes (`None` where query memory is unbounded).
#[cfg(not(target_os = "linux"))]
#[must_use]
pub const fn peak_bytes() -> Option<usize> {
    None
}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone /proc/self/statm descriptor published once at install or arm"
)]
static STATM: AtomicI32 = AtomicI32::new(-1);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "grant socket descriptor read lock-free on allocation failure, mutated under GRANT"
)]
static GRANTS: AtomicI32 = AtomicI32::new(-1);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone pointer to jemalloc's default arena-0 extent hooks"
)]
static DEFAULT_HOOKS: AtomicPtr<extent_hooks_t> = AtomicPtr::new(ptr::null_mut());

#[cfg(target_os = "linux")]
struct Ledger {
    hard_bytes: u64,
    floor_bytes: usize,
    frozen_image: usize,
    frozen_base_block: usize,
    tracked_bytes: usize,
    soft_bytes: usize,
    in_flight: usize,
    /// Bytes of the [`Mapping::File`] attempts in flight, which the limit covers above `soft_bytes`.
    file_bytes: usize,
    grew: bool,
    /// What the process maps beside its charged bytes, or zero until [`account`] states it.
    fixed_bytes: usize,
    charged_bytes: usize,
}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "one allocation-free lock for the ledger and grant socket"
)]
static GRANT: std::sync::Mutex<Ledger> = std::sync::Mutex::new(Ledger {
    hard_bytes: 0,
    floor_bytes: 0,
    frozen_image: 0,
    frozen_base_block: INITIAL_BASE_BLOCK,
    tracked_bytes: 0,
    soft_bytes: 0,
    in_flight: 0,
    file_bytes: 0,
    grew: false,
    fixed_bytes: 0,
    charged_bytes: 0,
});

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "serializes blocking grant-socket exchanges outside GRANT so covered charges and records never stall on OP_UP"
)]
static SOCKET: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(target_os = "linux")]
fn ledger() -> std::sync::MutexGuard<'static, Ledger> {
    match GRANT.lock() {
        Ok(guard) => guard,
        Err(_) => exit_grant(),
    }
}

#[cfg(target_os = "linux")]
fn socket_lock() -> std::sync::MutexGuard<'static, ()> {
    match SOCKET.lock() {
        Ok(guard) => guard,
        Err(_) => exit_grant(),
    }
}

#[cfg(target_os = "linux")]
enum Plan {
    Inactive,
    Refused,
    Done(usize),
    Up { fd: std::os::fd::RawFd, needed: usize, target: usize, count: usize },
    Down { fd: std::os::fd::RawFd, target: usize },
}

#[cfg(target_os = "linux")]
impl Ledger {
    fn arm_floor(&mut self, current: usize) -> io::Result<()> {
        self.apply_limit(self.floor_bytes)?;
        self.tracked_bytes = current;
        self.grew = false;
        // reason: each admission records the frozen baseline before measuring growth.
        BASELINE_BYTES.store(current, Ordering::Relaxed);
        // reason: each admission starts its own high-water mark from the frozen baseline.
        PEAK_BYTES.store(current, Ordering::Relaxed);
        Ok(())
    }

    fn apply_limit(&mut self, soft: usize) -> io::Result<()> {
        let limit = soft.saturating_add(self.file_bytes);
        let current = Some(u64::try_from(limit).map_err(|_overflow| io::ErrorKind::InvalidInput)?);
        let maximum = Some(self.hard_bytes);
        process::setrlimit(Resource::Data, Rlimit { current, maximum })?;
        self.soft_bytes = soft;
        Ok(())
    }

    fn open_statm(&mut self) -> io::Result<usize> {
        let statm = fs::open(c"/proc/self/statm", OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty())?;
        // reason: publishes the opened statm descriptor before enabling multi-threaded grants.
        STATM.store(statm.into_raw_fd(), Ordering::Release);
        let Some(current) = data_bytes() else {
            return Err(Error::from(io::ErrorKind::InvalidData));
        };
        self.tracked_bytes = current;
        Ok(current)
    }

    fn plan<F: FnOnce(&Self, usize) -> usize>(&self, want: F) -> Plan {
        // reason: reads the grant socket while serialized under `GRANT`.
        let grants_fd = GRANTS.load(Ordering::Acquire);
        if grants_fd < 0_i32 {
            return Plan::Inactive;
        }
        let Some(mapped) = data_bytes() else { exit_grant() };
        let count = mapped.saturating_sub(self.file_bytes);
        record_peak(count);
        let want = want(self, count);
        let current = self.soft_bytes;
        let accounted = self.accounted(self.charged_bytes);
        // Any jemalloc `base` mapping runs under `RLIMIT_DATA`, so `count > current` can only come
        // from an external mapping (such as `MAP_FIXED` over `PROT_NONE`), never a `base` block.
        if count <= current {
            observe_base_rise(count, self.tracked_bytes);
        }
        let effective = if self.in_flight == 0 { count } else { count.max(self.tracked_bytes) };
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
            Plan::Up { fd: grants_fd, needed, target, count }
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

    fn resize_file(&mut self, file_bytes: usize) -> io::Result<()> {
        let previous = core::mem::replace(&mut self.file_bytes, file_bytes);
        let applied = self.apply_limit(self.soft_bytes);
        if applied.is_err() {
            self.file_bytes = previous;
        }
        applied
    }
}

#[cfg(target_os = "linux")]
enum Settlement {
    Inactive(std::sync::MutexGuard<'static, Ledger>),
    Refused,
    Ready { lock: std::sync::MutexGuard<'static, Ledger>, count: usize },
}

#[cfg(target_os = "linux")]
fn settle_with<F: Fn(&Ledger, usize) -> usize>(
    socket: &mut Option<std::sync::MutexGuard<'static, ()>>,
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

#[cfg(target_os = "linux")]
fn settle_down_nonblocking() {
    let Ok(guard) = SOCKET.try_lock() else { return };
    let mut socket = Some(guard);
    drop(settle_with(&mut socket, |_, _| 0, None));
}

#[cfg(target_os = "linux")]
fn reserve_with_socket(guard: std::sync::MutexGuard<'static, ()>, bytes: usize, up_op: u8) -> bool {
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

#[cfg(target_os = "linux")]
struct HooksTable(
    #[expect(
        clippy::disallowed_types,
        reason = "written once while single-threaded before registering with jemalloc"
    )]
    core::cell::UnsafeCell<extent_hooks_t>,
);

#[cfg(target_os = "linux")]
// SAFETY: initialized once before registration in a single-threaded zygote, then read-only.
unsafe impl Sync for HooksTable {}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "initializes the single-threaded arena-0 extent hooks table"
)]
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

#[cfg(target_os = "linux")]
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

#[cfg(all(target_os = "linux", feature = "testing"))]
fn read_ctl_usize(name: &CStr) -> Option<usize> {
    let mut value: usize = 0;
    let mut size = size_of::<usize>();
    let status = ctl(name, (&raw mut value).cast::<c_void>(), &raw mut size, ptr::null_mut(), 0);
    if status == 0_i32 { Some(value) } else { None }
}

#[cfg(all(target_os = "linux", feature = "testing"))]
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
    let extents =
        pactive.checked_add(pdirty)?.checked_add(pmuzzy)?.checked_mul(param::page_size())?;
    mapped.checked_sub(extents)
}

#[cfg(target_os = "linux")]
/// Read writable data and stack bytes from this process's statm descriptor.
#[must_use]
pub fn data_bytes() -> Option<usize> {
    // reason: synchronizes with the descriptor published at install or arm.
    let raw = STATM.load(Ordering::Acquire);
    if raw < 0_i32 {
        return None;
    }
    // SAFETY: `STATM` stays open for the lifetime of the process until single-threaded `freeze`.
    let fd = unsafe { BorrowedFd::borrow_raw(raw) };
    let mut buffer = [0_u8; STATM_BYTES];
    let read = rustix::io::retry_on_intr(|| rustix::io::pread(fd, &mut buffer, 0)).ok()?;
    let slice = buffer.get(..read)?;
    let text = core::str::from_utf8(slice).ok()?;
    let pages: usize = text.split_ascii_whitespace().nth(STATM_DATA_FIELD)?.parse().ok()?;
    pages.checked_mul(param::page_size())
}

#[cfg(target_os = "linux")]
/// Wrap arena 0 before loading a declaration or spawning serving threads.
pub fn install(grants: UnixStream, floor: usize) -> io::Result<()> {
    let hard = process::getrlimit(Resource::Data).maximum.ok_or(io::ErrorKind::InvalidInput)?;
    let mut default: *mut extent_hooks_t = ptr::null_mut();
    let mut len = size_of::<*mut extent_hooks_t>();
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
    if default.is_null() {
        return Err(Error::from_raw_os_error(libc::EFAULT));
    }
    // reason: publishes the default hooks pointer before registration.
    DEFAULT_HOOKS.store(default, Ordering::Release);
    // SAFETY: default is non-null and points to jemalloc's static extent_hooks_t table.
    let mut table = unsafe { *default };
    table.alloc = Some(extent_alloc);
    table.dalloc = Some(extent_dalloc);
    let slot = WRAPPED_HOOKS.0.get();
    // SAFETY: single-threaded setup initializes WRAPPED_HOOKS before jemalloc reads it.
    unsafe { *slot = table };
    let mut wrapped = slot;
    let installed = ctl(
        c"arena.0.extent_hooks",
        ptr::null_mut(),
        ptr::null_mut(),
        (&raw mut wrapped).cast::<c_void>(),
        size_of::<*mut extent_hooks_t>(),
    );
    if installed != 0_i32 {
        return Err(Error::from_raw_os_error(installed));
    }
    let mut lock = ledger();
    lock.hard_bytes = hard;
    lock.floor_bytes = floor;
    lock.soft_bytes = floor;
    let current = lock.open_statm()?;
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

#[cfg(target_os = "linux")]
/// Arm a newly admitted worker after fork.
pub fn arm(grants: UnixStream) -> io::Result<()> {
    let mut lock = ledger();
    let current = lock.open_statm()?;
    lock.arm_floor(current)?;
    // reason: publishes the socket after setting the floor and tracking state.
    GRANTS.store(grants.into_raw_fd(), Ordering::Release);
    Ok(())
}

#[cfg(target_os = "linux")]
/// Borrows the armed worker's grant socket descriptor, or `None` outside an armed worker.
#[must_use]
pub fn grants_fd() -> Option<BorrowedFd<'static>> {
    // reason: synchronizes with the descriptor published at install or arm.
    let raw = GRANTS.load(Ordering::Acquire);
    if raw < 0_i32 {
        return None;
    }
    // SAFETY: `GRANTS` stays open for the lifetime of an armed worker until `_exit`.
    Some(unsafe { BorrowedFd::borrow_raw(raw) })
}

#[cfg(target_os = "linux")]
fn flush_and_purge() -> i32 {
    let flush = ctl(c"thread.tcache.flush", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0);
    if flush != 0_i32 {
        return flush;
    }
    ctl(c"arena.0.purge", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0)
}

#[cfg(target_os = "linux")]
/// Flushes thread cache and purges arena 0, lowering `RLIMIT_DATA` back to the frozen image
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
    let Some(current) = data_bytes() else { return false };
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

#[cfg(target_os = "linux")]
/// Raises `RLIMIT_DATA` soft back to `floor_bytes` and resets `PEAK_BYTES` for the next call.
pub fn rearm() -> io::Result<()> {
    ledger().arm_floor(data_bytes().ok_or(io::ErrorKind::InvalidData)?)
}

#[cfg(target_os = "linux")]
/// Flush the declaration's arena and measure its frozen image before fork.
pub fn freeze() -> io::Result<usize> {
    let purge = flush_and_purge();
    if purge != 0_i32 {
        return Err(Error::from_raw_os_error(purge));
    }
    let _socket_guard = socket_lock();
    let mut lock = ledger();
    let Some(image) = data_bytes() else {
        return Err(Error::from(io::ErrorKind::InvalidData));
    };
    for descriptor in [&GRANTS, &STATM] {
        // reason: stops using both descriptors before forking.
        let fd = descriptor.swap(-1, Ordering::AcqRel);
        if fd >= 0_i32 {
            // SAFETY: install, arm, or open_statm transferred ownership of the descriptor to this process.
            drop(unsafe { OwnedFd::from_raw_fd(fd) });
        }
    }
    let Some(floor) = image.checked_add(lock.floor_bytes) else {
        return Err(Error::from(io::ErrorKind::InvalidInput));
    };
    lock.frozen_image = image;
    // reason: captures the largest base block observed up to freeze under `GRANT`.
    lock.frozen_base_block = BASE_BLOCK.load(Ordering::Acquire);
    lock.floor_bytes = floor;
    lock.tracked_bytes = image;
    lock.grew = false;
    lock.apply_limit(image)?;
    Ok(image)
}

#[cfg(target_os = "linux")]
fn exit_grant() -> ! {
    // SAFETY: _exit ends the process immediately without allocating.
    unsafe { libc::_exit(EXIT_GRANT) }
}

#[cfg(target_os = "linux")]
/// Sends one complete grant request without allocating.
pub fn send_message(socket: BorrowedFd<'_>, op: u8, first: usize, second: usize) -> Option<()> {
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
            rustix::io::retry_on_intr(|| net::send(socket, slice, SendFlags::NOSIGNAL)).ok()?;
        if written == 0 {
            return None;
        }
        sent += written;
    }
    Some(())
}

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
#[clippy::has_significant_drop]
struct InFlight {
    file: usize,
}

#[cfg(target_os = "linux")]
impl Drop for InFlight {
    fn drop(&mut self) {
        {
            let mut lock = ledger();
            lock.in_flight -= 1;
            if self.file != 0 {
                let rest = lock.file_bytes - self.file;
                if lock.resize_file(rest).is_err() {
                    exit_grant();
                }
            }
        }
        settle_down_nonblocking();
    }
}

#[cfg(target_os = "linux")]
/// Reserve `mapping` up front, returning `None` if refused, and hold the grant across `attempt`.
///
/// Unhooked mappings created during `attempt` (such as fixed thread stacks) stay inside
/// `tracked_bytes` instead of inflating `BASE_BLOCK` or failing with `EAGAIN`.
pub fn try_granted<T, E, F: FnOnce() -> Result<T, E>>(
    mapping: Mapping,
    attempt: F,
) -> Option<Result<T, E>> {
    let (bytes, file) = match mapping {
        Mapping::Memory(bytes) => (bytes, 0),
        Mapping::File(bytes) => (0, bytes),
    };
    let _in_flight_guard = {
        let mut socket = None;
        match settle_with(&mut socket, |_, _| bytes, Some(OP_UP)) {
            Settlement::Refused => return None,
            Settlement::Inactive(mut lock) => {
                lock.in_flight += 1;
                InFlight { file: 0 }
            }
            Settlement::Ready { mut lock, count } => {
                if file != 0 {
                    let files = lock.file_bytes + file;
                    lock.resize_file(files).ok()?;
                }
                lock.update_tracked(count, bytes);
                lock.in_flight += 1;
                InFlight { file }
            }
        }
    };
    Some(attempt())
}

#[cfg(target_os = "linux")]
fn observe_base_rise(count: usize, expected: usize) {
    let rise = count.saturating_sub(expected);
    if rise >= HUGEPAGE_BYTES {
        // reason: publishes the largest unhooked jemalloc base block while holding `GRANT`.
        let _ = BASE_BLOCK.fetch_max(rise, Ordering::Release);
    }
}

#[cfg(target_os = "linux")]
/// Reconcile the kernel data limit with current mappings and release unused headroom.
pub fn settle() -> bool {
    let mut socket = None;
    !matches!(settle_with(&mut socket, |_, _| 0, Some(OP_UP)), Settlement::Refused)
}

#[cfg(target_os = "linux")]
/// Starts accounting for charged bytes beside the `fixed` ones the process maps whatever it
/// serves: its image, thread stacks and base heap.
pub fn account(fixed: usize) {
    ledger().fixed_bytes = fixed;
}

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
/// Like [`reserve`], taking already-granted headroom first and otherwise asking the pool for
/// immediately free bytes via [`OP_TRY_UP`] without waiting on the pool or preempting SQL workers.
#[must_use]
pub fn reserve_free(bytes: usize) -> bool {
    if ledger().cover_charged(bytes) {
        return true;
    }
    let Ok(socket) = SOCKET.try_lock() else { return false };
    reserve_with_socket(socket, bytes, OP_TRY_UP)
}

#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
/// Arena-0 extent allocation hook settling and accounting every mapping it forwards.
///
/// # Safety
///
/// Called only by jemalloc for arena 0 with valid non-null `zero` and `commit` pointers after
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
    // SAFETY: forwards jemalloc's arena-0 extent allocation request to its default hook.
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

#[cfg(target_os = "linux")]
/// Arena-0 extent deallocation hook settling after unmapping.
///
/// # Safety
///
/// Called only by jemalloc for arena 0 with an extent previously returned by [`extent_alloc`]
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
        // SAFETY: forwards jemalloc's arena-0 extent deallocation request to its default hook.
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
            Plan::Inactive | Plan::Refused | Plan::Up { fd: _, needed: _, target: _, count: _ } => {
                false
            }
        }
    };
    if need_settle {
        settle_down_nonblocking();
    }
    false
}
