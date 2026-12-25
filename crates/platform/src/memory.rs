//! Memory that processes share.

use std::io;
#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd as _;
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};

use rustix::fs::{self, Mode};
#[cfg(target_os = "linux")]
use rustix::fs::{MemfdFlags, OFlags, SealFlags};
#[cfg(target_os = "macos")]
use rustix::io::Errno;
#[cfg(target_os = "macos")]
use rustix::process;
#[cfg(target_os = "macos")]
use rustix::shm;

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
