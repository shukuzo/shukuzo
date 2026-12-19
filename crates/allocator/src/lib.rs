//! The global allocator Shukuzo uses on each platform.

#![expect(
    unsafe_code,
    reason = "UNSAFE-2 entries 1 and 7: implement GlobalAlloc, wrap jemalloc extent hooks, export malloc_conf and exit on failure"
)]

mod hooks;

use core::alloc::{GlobalAlloc, Layout};
use core::ptr;
use core::sync::atomic::{AtomicI32, Ordering};
#[cfg(not(target_os = "linux"))]
use std::alloc::System;
use std::os::fd::{FromRawFd as _, IntoRawFd as _, OwnedFd};
use std::os::unix::net::UnixStream;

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

/// Grant socket operation requesting a higher soft writable memory limit.
pub const OP_UP: u8 = 1;

/// Grant socket operation reporting a lowered soft writable memory limit.
pub const OP_DOWN: u8 = 2;

/// Fixed wire size of a grant message: one opcode byte plus two little-endian `u64` limits.
pub const MESSAGE_BYTES: usize = 17;

/// Fixed wire size of a grant reply: one little-endian `u64` limit (`0` when refused).
pub const REPLY_BYTES: usize = 8;

#[expect(
    clippy::disallowed_types,
    reason = "standalone grant socket descriptor owned by the single-threaded process"
)]
static GRANTS: AtomicI32 = AtomicI32::new(-1);

/// Settle soft `RLIMIT_DATA` to admit the current data count plus `want` bytes.
///
/// Returns `true` when the limit admits `count + want` (or when unarmed / non-Linux), and
/// `false` when the node refused the required limit.
#[must_use]
pub fn settle(want: usize) -> bool {
    hooks::settle(want)
}

/// Settle for `bytes` before running `attempt`, then settle afterwards.
pub fn granted<T, E, F: FnOnce() -> Result<T, E>>(bytes: usize, attempt: F) -> Result<T, E> {
    let _ = hooks::settle(bytes);
    let outcome = hooks::hold(attempt);
    let _ = hooks::settle(0);
    outcome
}

/// Read the process's current writable data size (`VmData + VmStk`) from `/proc/self/statm`.
#[must_use]
pub fn data_bytes() -> Option<usize> {
    hooks::data_bytes()
}

/// Open a fresh `/proc/self/statm` descriptor for the current process after `fork`.
/// Returns `0` on success or a raw OS error number.
#[must_use]
pub fn open_statm() -> i32 {
    hooks::open_statm()
}

/// Install arena-0 extent hooks on Linux and arm the grant socket for the zygote's declaration.
/// Returns `0` on success or a raw OS error number.
#[must_use]
pub fn install(grants: UnixStream, floor: usize) -> i32 {
    hooks::install(grants, floor)
}

/// Arm the single-threaded worker with its grant socket and floor limit.
/// Returns `0` on success or a raw OS error number.
#[must_use]
pub fn arm(grants: UnixStream, floor: usize) -> i32 {
    hooks::arm(grants, floor)
}

/// Flush allocator caches, disarm grants, and close the grant and `statm` descriptors.
/// Returns `0` on success or a raw OS error number.
#[must_use]
pub fn disarm() -> i32 {
    hooks::disarm()
}

pub(crate) fn store_grants(grants: UnixStream) {
    // reason: single-threaded setup publishes the grant socket descriptor.
    let previous = GRANTS.swap(grants.into_raw_fd(), Ordering::Relaxed);
    if previous >= 0_i32 {
        // SAFETY: store_grants owned any previously stored descriptor exclusively.
        let _ = unsafe { OwnedFd::from_raw_fd(previous) };
    }
}

pub(crate) fn close_grants() {
    // reason: single-threaded teardown detaches the grant socket descriptor.
    let fd = GRANTS.swap(-1, Ordering::Relaxed);
    if fd >= 0_i32 {
        // SAFETY: store_grants transferred unique ownership of fd and no other copy exists.
        let _ = unsafe { OwnedFd::from_raw_fd(fd) };
    }
}

// reason: barrier keeping the failure path out of successful allocations under LTO.
#[cold]
#[inline(never)]
fn failed() -> *mut u8 {
    // reason: only the descriptor presence is observed, and only on allocation failure.
    if GRANTS.load(Ordering::Relaxed) < 0_i32 {
        return ptr::null_mut();
    }
    // SAFETY: _exit takes any status and runs no cleanup that might allocate.
    unsafe { libc::_exit(EXIT_ALLOCATION) }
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
