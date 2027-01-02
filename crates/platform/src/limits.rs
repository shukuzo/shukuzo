//! What the machine has for one process.

#[cfg(target_os = "macos")]
use core::ffi::CStr;
use std::io::{self, Error};
#[cfg(target_os = "linux")]
use std::io::{ErrorKind, Read as _};

use rustix::process::{self, Resource};

/// The machine's memory.
pub fn machine_bytes() -> io::Result<usize> {
    cfg_select! {
        target_os = "linux" => {
            // The total is in the first line, so what a longer file has more is not needed.
            let mut content = [0; 4096];
            let length = std::fs::File::open("/proc/meminfo")?.read(&mut content)?;
            let content = content.get(..length).and_then(|content| str::from_utf8(content).ok());
            let Some(bytes) = content.and_then(total_memory) else {
                let message = "missing or invalid MemTotal in /proc/meminfo";
                return Err(Error::new(ErrorKind::InvalidData, message));
            };
            Ok(bytes)
        }
        target_os = "macos" => {
            let mut bytes: u64 = 0;
            read_control(c"hw.memsize", &mut bytes)?;
            usize::try_from(bytes).map_err(Error::other)
        }
    }
}

/// How many files the process may ever open at once.
pub fn most_descriptors() -> io::Result<usize> {
    cfg_select! {
        target_os = "linux" => {
            let limit = process::getrlimit(Resource::Nofile).maximum.unwrap_or(u64::MAX);
            usize::try_from(limit).map_err(Error::other)
        }
        target_os = "macos" => {
            let mut most: i32 = 0;
            read_control(c"kern.maxfilesperproc", &mut most)?;
            let limit = process::getrlimit(Resource::Nofile).maximum.unwrap_or(u64::MAX);
            usize::try_from(limit.min(u64::from(most.cast_unsigned()))).map_err(Error::other)
        }
    }
}

#[cfg(target_os = "linux")]
fn total_memory(meminfo: &str) -> Option<usize> {
    let total = meminfo.lines().filter_map(|line| line.strip_prefix("MemTotal:")).next()?;
    let kib: usize = total.split_ascii_whitespace().next()?.parse().ok()?;
    kib.checked_mul(1024)
}

/// Reads the number that the kernel keeps by `name`.
#[cfg(target_os = "macos")]
fn read_control<T: Copy>(name: &CStr, value: &mut T) -> io::Result<()> {
    let mut size = size_of::<T>();
    let nothing = core::ptr::null_mut();
    // SAFETY: the name ends in a zero byte, and `value` has `size` writable bytes.
    let status = unsafe {
        libc::sysctlbyname(name.as_ptr(), (&raw mut *value).cast(), &raw mut size, nothing, 0)
    };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    #[test]
    fn the_machine_total_is_read_in_kibibytes() {
        let total = crate::limits::total_memory;
        assert_eq!(total("MemTotal:       33554432 kB\nMemFree:        1000 kB\n"), Some(32 << 30));
        assert_eq!(total("MemFree:        1000 kB\n"), None);
        assert_eq!(total("MemTotal:  18446744073709551615 kB\n"), None);
    }
}
