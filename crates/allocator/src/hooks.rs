//! Arena-0 jemalloc extent hooks and `/proc/self/statm` limit settlement on Linux.

#[cfg(target_os = "linux")]
use core::ffi::{CStr, c_uint, c_void};
#[cfg(target_os = "linux")]
use core::ptr;
#[cfg(target_os = "linux")]
use core::sync::atomic::{AtomicI32, AtomicPtr, AtomicUsize, Ordering};
#[cfg(target_os = "linux")]
use std::os::fd::{AsFd as _, BorrowedFd, FromRawFd as _, IntoRawFd as _, OwnedFd};
use std::os::unix::net::UnixStream;

#[cfg(target_os = "linux")]
use rustix::fs::{self, Mode, OFlags};
#[cfg(target_os = "linux")]
use rustix::net::{self, RecvFlags, SendFlags};
#[cfg(target_os = "linux")]
use rustix::param;
#[cfg(target_os = "linux")]
use rustix::process::{self, Resource};
#[cfg(target_os = "linux")]
use tikv_jemalloc_sys::extent_hooks_t;

/// The grant exchange, `statm` read, or kernel limit change failed.
#[cfg(target_os = "linux")]
const EXIT_GRANT: i32 = 74;

/// Initial cached page size before [`install`] reads the kernel page size.
#[cfg(target_os = "linux")]
const DEFAULT_PAGE_BYTES: usize = 4096;

/// Stack buffer size for one `pread` of `/proc/self/statm`.
#[cfg(target_os = "linux")]
const STATM_BYTES: usize = 128;

/// Zero-based index of the `data` (`VmData + VmStk`) field in `/proc/self/statm`.
#[cfg(target_os = "linux")]
const STATM_DATA_FIELD: usize = 5;

/// Denominator for proportional headroom (`count / 128`) above [`crate::HEAD_BYTES`].
#[cfg(target_os = "linux")]
const HEAD_DIVISOR: usize = 128;

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone /proc/self/statm descriptor owned by the single-threaded process"
)]
static STATM: AtomicI32 = AtomicI32::new(-1);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone floor bytes below which settle never lowers soft RLIMIT_DATA"
)]
static FLOOR_BYTES: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone current soft RLIMIT_DATA bytes tracked by the single-threaded process"
)]
static SOFT_BYTES: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone cached system page bytes read once when installing hooks"
)]
static PAGE_BYTES: AtomicUsize = AtomicUsize::new(DEFAULT_PAGE_BYTES);

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "standalone pointer to jemalloc's default arena-0 extent hooks"
)]
static DEFAULT_HOOKS: AtomicPtr<extent_hooks_t> = AtomicPtr::new(ptr::null_mut());

#[cfg(target_os = "linux")]
struct HooksTable(
    #[expect(
        clippy::disallowed_types,
        reason = "written once while single-threaded before registering with jemalloc"
    )]
    core::cell::UnsafeCell<extent_hooks_t>,
);

// SAFETY: initialized once before registration in a single-threaded zygote, then read-only.
#[cfg(target_os = "linux")]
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

#[cfg(target_os = "linux")]
pub(crate) fn open_statm() -> i32 {
    let opened =
        match fs::open(c"/proc/self/statm", OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty()) {
            Ok(fd) => fd,
            Err(error) => return error.raw_os_error(),
        };
    // reason: single-threaded setup publishes this process's own statm descriptor.
    let previous = STATM.swap(opened.into_raw_fd(), Ordering::Relaxed);
    if previous >= 0_i32 {
        // SAFETY: open_statm owned any previously stored descriptor exclusively.
        let _ = unsafe { OwnedFd::from_raw_fd(previous) };
    }
    0_i32
}

#[cfg(not(target_os = "linux"))]
pub(crate) const fn open_statm() -> i32 {
    0_i32
}

#[cfg(target_os = "linux")]
fn close_statm() {
    // reason: single-threaded teardown detaches statm so it is never inherited across fork.
    let fd = STATM.swap(-1, Ordering::Relaxed);
    if fd >= 0_i32 {
        // SAFETY: open_statm transferred unique ownership of fd and no other copy exists.
        let _ = unsafe { OwnedFd::from_raw_fd(fd) };
    }
}

#[cfg(target_os = "linux")]
fn read_statm_bytes(fd: BorrowedFd<'_>) -> Option<usize> {
    let mut buffer = [0_u8; STATM_BYTES];
    let read = rustix::io::retry_on_intr(|| rustix::io::pread(fd, &mut buffer, 0)).ok()?;
    let slice = buffer.get(..read)?;
    let text = core::str::from_utf8(slice).ok()?;
    let pages: usize = text.split_ascii_whitespace().nth(STATM_DATA_FIELD)?.parse().ok()?;
    // reason: single-threaded process reads its cached page size.
    pages.checked_mul(PAGE_BYTES.load(Ordering::Relaxed))
}

#[cfg(target_os = "linux")]
pub(crate) fn data_bytes() -> Option<usize> {
    // reason: single-threaded process checks its open statm descriptor first.
    let fd = STATM.load(Ordering::Relaxed);
    if fd >= 0_i32 {
        // SAFETY: open_statm owns fd and close_statm clears STATM before closing it.
        let statm = unsafe { BorrowedFd::borrow_raw(fd) };
        return read_statm_bytes(statm);
    }
    let opened =
        fs::open(c"/proc/self/statm", OFlags::RDONLY | OFlags::CLOEXEC, Mode::empty()).ok()?;
    // reason: publishes page size if data_bytes is called before install.
    PAGE_BYTES.store(param::page_size(), Ordering::Relaxed);
    read_statm_bytes(opened.as_fd())
}

#[cfg(not(target_os = "linux"))]
pub(crate) const fn data_bytes() -> Option<usize> {
    None
}

#[cfg(target_os = "linux")]
pub(crate) fn install(grants: UnixStream, floor: usize) -> i32 {
    // reason: single-threaded setup publishes page size before enabling hooks.
    PAGE_BYTES.store(param::page_size(), Ordering::Relaxed);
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
        return status;
    }
    if default.is_null() {
        return libc::EFAULT;
    }
    // reason: single-threaded setup publishes the default hooks pointer before registration.
    DEFAULT_HOOKS.store(default, Ordering::Relaxed);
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
        return installed;
    }
    arm(grants, floor)
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn install(grants: UnixStream, _floor: usize) -> i32 {
    crate::store_grants(grants);
    0_i32
}

#[cfg(target_os = "linux")]
pub(crate) fn arm(grants: UnixStream, floor: usize) -> i32 {
    // reason: single-threaded setup checks whether open_statm already opened this process's fd.
    if STATM.load(Ordering::Relaxed) < 0_i32 {
        let opened = open_statm();
        if opened != 0_i32 {
            return opened;
        }
    }
    // reason: single-threaded setup publishes the slot floor before enabling grants.
    FLOOR_BYTES.store(floor, Ordering::Relaxed);
    // reason: single-threaded setup publishes the initial soft limit before enabling grants.
    SOFT_BYTES.store(floor, Ordering::Relaxed);
    crate::store_grants(grants);
    0_i32
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn arm(grants: UnixStream, _floor: usize) -> i32 {
    crate::store_grants(grants);
    0_i32
}

#[cfg(target_os = "linux")]
pub(crate) fn disarm() -> i32 {
    let flush = ctl(c"thread.tcache.flush", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0);
    let purge = if flush == 0_i32 {
        ctl(c"arena.0.purge", ptr::null_mut(), ptr::null_mut(), ptr::null_mut(), 0)
    } else {
        flush
    };
    crate::close_grants();
    close_statm();
    // reason: single-threaded teardown clears floor before fork.
    FLOOR_BYTES.store(0, Ordering::Relaxed);
    // reason: single-threaded teardown clears current limit before fork.
    SOFT_BYTES.store(0, Ordering::Relaxed);
    purge
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn disarm() -> i32 {
    crate::close_grants();
    0_i32
}

#[cfg(target_os = "linux")]
fn exit_grant() -> ! {
    // SAFETY: _exit ends the process immediately without allocating.
    unsafe { libc::_exit(EXIT_GRANT) }
}

#[cfg(target_os = "linux")]
fn exchange(socket: BorrowedFd<'_>, op: u8, first: usize, second: usize) -> Option<usize> {
    let [a0, a1, a2, a3, a4, a5, a6, a7] = u64::try_from(first).ok()?.to_le_bytes();
    let [b0, b1, b2, b3, b4, b5, b6, b7] = u64::try_from(second).ok()?.to_le_bytes();
    let message = [op, a0, a1, a2, a3, a4, a5, a6, a7, b0, b1, b2, b3, b4, b5, b6, b7];
    let mut sent = 0;
    // Bound: each successful send advances the offset until all 17 bytes are sent.
    while sent < crate::MESSAGE_BYTES {
        let slice = message.get(sent..)?;
        let written =
            rustix::io::retry_on_intr(|| net::send(socket, slice, SendFlags::NOSIGNAL)).ok()?;
        if written == 0 {
            return None;
        }
        sent += written;
    }
    let mut reply = [0_u8; crate::REPLY_BYTES];
    let mut received = 0;
    // Bound: each successful recv advances the offset until all 8 reply bytes arrive.
    while received < crate::REPLY_BYTES {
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
fn apply_limit(soft: usize) -> Option<()> {
    let mut data = process::getrlimit(Resource::Data);
    let value = u64::try_from(soft).ok()?;
    if let Some(maximum) = data.maximum
        && value > maximum
    {
        return None;
    }
    data.current = Some(value);
    process::setrlimit(Resource::Data, data).ok()
}

#[cfg(target_os = "linux")]
fn settle_up(socket: BorrowedFd<'_>, current: usize, needed: usize, target: usize) -> bool {
    let Some(granted) = exchange(socket, crate::OP_UP, needed, target) else { exit_grant() };
    if granted == 0 {
        return false;
    }
    if granted > current {
        if apply_limit(granted).is_none() {
            exit_grant();
        }
        // reason: single-threaded process tracks its current soft limit.
        SOFT_BYTES.store(granted, Ordering::Relaxed);
    }
    true
}

#[cfg(target_os = "linux")]
fn settle_down_to(socket: BorrowedFd<'_>, target: usize) {
    if apply_limit(target).is_none() {
        exit_grant();
    }
    // reason: single-threaded process tracks its current soft limit.
    SOFT_BYTES.store(target, Ordering::Relaxed);
    if exchange(socket, crate::OP_DOWN, target, 0).is_none() {
        exit_grant();
    }
}

// A link can allocate and free metadata before mapping the file it asked for.
#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "the single-threaded worker's extent hooks observe nested mapping attempts"
)]
static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);

#[cfg(target_os = "linux")]
#[clippy::has_significant_drop]
struct InFlight;

#[cfg(target_os = "linux")]
impl InFlight {
    fn enter() -> Self {
        // reason: only the worker thread enters and leaves a mapping attempt.
        let _ = IN_FLIGHT.fetch_add(1, Ordering::Relaxed);
        Self
    }
}

#[cfg(target_os = "linux")]
impl Drop for InFlight {
    fn drop(&mut self) {
        // reason: each attempt ends once, including on unwind.
        let _ = IN_FLIGHT.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) fn hold<T, F: FnOnce() -> T>(attempt: F) -> T {
    cfg_select! {
        target_os = "linux" => {
            let _guard = InFlight::enter();
            attempt()
        }
        _ => attempt(),
    }
}

#[cfg(target_os = "linux")]
#[derive(Clone, Copy)]
enum Direction {
    Both,
    DownOnly,
}

#[cfg(target_os = "linux")]
fn settle_inner(want: usize, direction: Direction) -> bool {
    // reason: single-threaded process reads its own grant descriptor.
    let grants_fd = crate::GRANTS.load(Ordering::Relaxed);
    if grants_fd < 0_i32 {
        return true;
    }
    // reason: single-threaded process reads its own statm descriptor.
    let statm_fd = STATM.load(Ordering::Relaxed);
    if statm_fd < 0_i32 {
        exit_grant();
    }
    // SAFETY: open_statm owns statm_fd and close_statm clears STATM before closing it.
    let statm = unsafe { BorrowedFd::borrow_raw(statm_fd) };
    let Some(count) = read_statm_bytes(statm) else { exit_grant() };
    let Some(sum) = count.checked_add(want) else { return false };
    let Some(rounded) = sum.checked_next_multiple_of(crate::GRANT_BYTES) else { return false };
    // reason: single-threaded process reads its own floor limit.
    let floor = FLOOR_BYTES.load(Ordering::Relaxed);
    // reason: single-threaded process reads its own current soft limit.
    let current = SOFT_BYTES.load(Ordering::Relaxed);
    let Some(head) =
        crate::HEAD_BYTES.max(count / HEAD_DIVISOR).checked_next_multiple_of(crate::GRANT_BYTES)
    else {
        return false;
    };
    let Some(wanted) = rounded.checked_add(head) else { return false };
    let needed = rounded.max(floor);
    let target = wanted.max(floor);
    // SAFETY: store_grants owns grants_fd and close_grants clears GRANTS before closing it.
    let socket = unsafe { BorrowedFd::borrow_raw(grants_fd) };
    if matches!(direction, Direction::Both) && current < target {
        return settle_up(socket, current, needed, target);
    }
    let ceiling = sum.saturating_add(head.saturating_mul(2));
    let excess = current > target && current >= ceiling;
    // reason: only a release outside a mapping attempt can return its unused grant.
    if excess && want == 0 && IN_FLIGHT.load(Ordering::Relaxed) == 0 {
        settle_down_to(socket, target);
    }
    true
}

#[cfg(target_os = "linux")]
pub(crate) fn settle(want: usize) -> bool {
    settle_inner(want, Direction::Both)
}

#[cfg(not(target_os = "linux"))]
pub(crate) const fn settle(_want: usize) -> bool {
    true
}

/// Arena-0 extent allocation hook settling before fresh mappings and passing `new_addr` through.
///
/// # Safety
///
/// Called only by jemalloc for arena 0 with valid non-null `zero` and `commit` pointers after
/// [`install`] has published `DEFAULT_HOOKS`.
#[cfg(target_os = "linux")]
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
    let default = DEFAULT_HOOKS.load(Ordering::Relaxed);
    // SAFETY: jemalloc's default extent_hooks_t lives for the process lifetime.
    let Some(alloc_fn) = (unsafe { (*default).alloc }) else { return ptr::null_mut() };
    if new_addr.is_null() {
        // reason: single-threaded process reads its cached page size.
        let page = PAGE_BYTES.load(Ordering::Relaxed);
        let extra = if alignment > page { alignment } else { 0 };
        let Some(want) = size.checked_add(extra) else { return ptr::null_mut() };
        if !settle(want) {
            return ptr::null_mut();
        }
    }
    // SAFETY: forwards jemalloc's arena-0 extent allocation request to its default hook.
    let mapped = unsafe { alloc_fn(default, new_addr, size, alignment, zero, commit, arena_ind) };
    if new_addr.is_null() && mapped.is_null() {
        let _ = settle_inner(0, Direction::DownOnly);
    }
    mapped
}

/// Arena-0 extent deallocation hook settling after unmapping.
///
/// # Safety
///
/// Called only by jemalloc for arena 0 with an extent previously returned by [`extent_alloc`]
/// after [`install`] has published `DEFAULT_HOOKS`.
#[cfg(target_os = "linux")]
unsafe extern "C" fn extent_dalloc(
    _hooks: *mut extent_hooks_t,
    addr: *mut c_void,
    size: usize,
    committed: bool,
    arena_ind: c_uint,
) -> bool {
    // reason: default hooks pointer was published before registration.
    let default = DEFAULT_HOOKS.load(Ordering::Relaxed);
    // SAFETY: jemalloc's default extent_hooks_t lives for the process lifetime.
    let Some(dalloc_fn) = (unsafe { (*default).dalloc }) else { return true };
    // SAFETY: forwards jemalloc's arena-0 extent deallocation request to its default hook.
    let opted_out = unsafe { dalloc_fn(default, addr, size, committed, arena_ind) };
    if opted_out {
        return true;
    }
    let _ = settle(0);
    false
}
