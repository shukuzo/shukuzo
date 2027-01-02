//! What the kernel counts of a process's memory, and memory that processes share.

#[cfg(target_os = "linux")]
use core::sync::atomic::{AtomicI32, Ordering};
use std::io;
#[cfg(target_os = "macos")]
use std::io::Error;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd as _;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
#[cfg(target_os = "linux")]
use std::os::fd::{FromRawFd as _, IntoRawFd as _};

use rustix::fs::{self, Mode};
#[cfg(target_os = "linux")]
use rustix::fs::{MemfdFlags, OFlags, SealFlags};
#[cfg(target_os = "macos")]
use rustix::io::Errno;
#[cfg(target_os = "macos")]
use rustix::process;
#[cfg(target_os = "macos")]
use rustix::shm;

/// Whether [`counted_bytes`] takes in address space that is reserved or that a file backs. Linux
/// counts the private pages that a process may write.
pub const COUNTS_ADDRESS_SPACE: bool = cfg!(target_os = "macos");

/// The environment variable of jemalloc's options.
pub const JEMALLOC_OPTIONS: &str =
    if cfg!(target_os = "macos") { "_RJEM_MALLOC_CONF" } else { "MALLOC_CONF" };

/// jemalloc's options in a process whose memory is bounded. It leaves huge pages to the kernel,
/// which gives none after [`crate::process::refuse_huge_pages`], and which macOS does not have.
pub const BOUNDED_JEMALLOC: &str = if cfg!(target_os = "macos") {
    "narenas:1,retain:false,background_thread:false,dirty_decay_ms:0,muzzy_decay_ms:0,oversize_threshold:0"
} else {
    "thp:default,narenas:1,retain:false,background_thread:false,dirty_decay_ms:0,muzzy_decay_ms:0,oversize_threshold:0"
};

/// Stack buffer size for one `pread` of `/proc/self/statm`.
#[cfg(target_os = "linux")]
const STATM_BYTES: usize = 128;

/// Zero-based index of the `data` (`VmData + VmStk`) field in `/proc/self/statm`.
#[cfg(target_os = "linux")]
const STATM_DATA_FIELD: usize = 5;

#[cfg(target_os = "linux")]
#[expect(clippy::disallowed_types, reason = "one descriptor of the process, read lock-free")]
static STATM: AtomicI32 = AtomicI32::new(-1);

/// Opens this process's count, which needs a descriptor on Linux, and returns how much of it is not
/// the process's own memory: the libraries that all processes of macOS share, foremost.
///
/// A forked child opens its own.
pub fn open_count() -> io::Result<usize> {
    cfg_select! {
        target_os = "linux" => {
            let flags = OFlags::RDONLY | OFlags::CLOEXEC;
            let statm = fs::open(c"/proc/self/statm", flags, Mode::empty())?;
            // reason: publishes the opened descriptor to every thread.
            STATM.store(statm.into_raw_fd(), Ordering::Release);
            Ok(0)
        }
        target_os = "macos" => {
            let counted = counted_bytes().ok_or(io::ErrorKind::InvalidData)?;
            let mut usage = libc::rusage_info_v4::default();
            let process = process::getpid().as_raw_pid();
            // SAFETY: the fourth version of the call fills a `rusage_info_v4`.
            let status = unsafe {
                libc::proc_pid_rusage(process, libc::RUSAGE_INFO_V4, (&raw mut usage).cast())
            };
            if status != 0_i32 {
                return Err(Error::last_os_error());
            }
            let own = usize::try_from(usage.ri_phys_footprint).map_err(Error::other)?;
            Ok(counted.saturating_sub(own))
        }
    }
}

/// Closes the count before a fork. No other thread may read it any more.
pub fn close_count() {
    cfg_select! {
        target_os = "linux" => {
            // reason: takes the descriptor that `open_count` published.
            let statm = STATM.swap(-1, Ordering::AcqRel);
            if statm >= 0_i32 {
                // SAFETY: `open_count` gave the descriptor to `STATM`, which no longer holds it.
                drop(unsafe { OwnedFd::from_raw_fd(statm) });
            }
        }
        target_os = "macos" => {}
    }
}

/// What the kernel holds against `RLIMIT_DATA`, read without allocating.
pub fn counted_bytes() -> Option<usize> {
    cfg_select! {
        target_os = "linux" => {
            // reason: synchronizes with the descriptor that `open_count` published.
            let raw = STATM.load(Ordering::Acquire);
            if raw < 0_i32 {
                return None;
            }
            // SAFETY: `STATM` stays open until the single-threaded `close_count`.
            let statm = unsafe { BorrowedFd::borrow_raw(raw) };
            let mut buffer = [0_u8; STATM_BYTES];
            let read =
                rustix::io::retry_on_intr(|| rustix::io::pread(statm, &mut buffer, 0)).ok()?;
            let text = core::str::from_utf8(buffer.get(..read)?).ok()?;
            let pages: usize =
                text.split_ascii_whitespace().nth(STATM_DATA_FIELD)?.parse().ok()?;
            pages.checked_mul(rustix::param::page_size())
        }
        target_os = "macos" => {
            let mut info = libc::mach_task_basic_info::default();
            let mut words = libc::MACH_TASK_BASIC_INFO_COUNT;
            #[expect(deprecated, reason = "the replacement is a crate for this one constant")]
            // SAFETY: the port of the calling task is always there.
            let task = unsafe { libc::mach_task_self() };
            // SAFETY: the kernel writes at most `words` words, the size of `info`.
            let status = unsafe {
                libc::task_info(
                    task,
                    libc::MACH_TASK_BASIC_INFO,
                    (&raw mut info).cast(),
                    &raw mut words,
                )
            };
            if status != libc::KERN_SUCCESS {
                return None;
            }
            usize::try_from(info.virtual_size).ok()
        }
    }
}

/// Zeroed memory of `bytes`: what `map` made of its only writable descriptor, and one that reads it.
///
/// No process can map it writable again. On Linux the seal refuses what opening the descriptor anew
/// allows, and on macOS its name is gone before `map` sees it.
pub fn shared<T, F: FnOnce(BorrowedFd<'_>) -> io::Result<T>>(
    bytes: u64,
    map: F,
) -> io::Result<(T, OwnedFd)> {
    cfg_select! {
        target_os = "linux" => {
            let writable = fs::memfd_create(
                c"shukuzo-shared-page",
                MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
            )?;
            fs::ftruncate(&writable, bytes)?;
            let mapped = map(writable.as_fd())?;
            fs::fcntl_add_seals(
                &writable,
                SealFlags::SHRINK | SealFlags::GROW | SealFlags::FUTURE_WRITE | SealFlags::SEAL,
            )?;
            let path = format!("/proc/self/fd/{}", writable.as_raw_fd());
            let flags = OFlags::RDONLY | OFlags::CLOEXEC;
            Ok((mapped, fs::open(path.as_str(), flags, Mode::empty())?))
        }
        target_os = "macos" => {
            let (writable, readable) = unnamed()?;
            fs::ftruncate(&writable, bytes)?;
            Ok((map(writable.as_fd())?, readable))
        }
    }
}

/// Opens new shared memory for both, then only for reading.
#[cfg(target_os = "macos")]
fn unnamed() -> rustix::io::Result<(OwnedFd, OwnedFd)> {
    let process = process::getpid();
    let mut attempt: u32 = 0;
    // Bound: another thread holds a name for two calls.
    loop {
        let name = format!("/shukuzo.{process}.{attempt}");
        let flags = shm::OFlags::CREATE | shm::OFlags::EXCL | shm::OFlags::RDWR;
        match shm::open(name.as_str(), flags, Mode::RUSR | Mode::WUSR) {
            Ok(writable) => {
                let readable = shm::open(name.as_str(), shm::OFlags::RDONLY, Mode::empty());
                shm::unlink(name.as_str())?;
                return Ok((writable, readable?));
            }
            Err(Errno::EXIST) => attempt += 1,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsRawFd as _;

    use rustix::fs::{self, Mode, OFlags};
    use rustix::io::Errno;

    use crate::memory;

    #[test]
    fn shared_memory_opened_anew_stays_read_only() {
        let ((), readable) = memory::shared(4096, |_| Ok(())).unwrap();
        let path = format!("/dev/fd/{}", readable.as_raw_fd());
        let opened = fs::open(path.as_str(), OFlags::RDWR | OFlags::CLOEXEC, Mode::empty())
            .and_then(|writable| rustix::io::write(&writable, &[0; 8]));
        assert!(matches!(opened, Err(Errno::ACCESS | Errno::PERM | Errno::BADF)), "{opened:?}");
    }
}
