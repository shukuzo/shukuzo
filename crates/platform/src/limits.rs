//! What the machine has for one process.

#[cfg(target_os = "macos")]
use core::ffi::CStr;
#[cfg(target_os = "linux")]
use std::io::ErrorKind;
use std::io::{self, Error};

use rustix::process::{self, Resource};

/// The machine's memory.
pub fn machine_bytes() -> io::Result<usize> {
    cfg_select! {
        target_os = "linux" => {
            total_memory(&std::fs::read_to_string("/proc/meminfo")?).ok_or_else(|| {
                Error::new(ErrorKind::InvalidData, "missing or invalid MemTotal in /proc/meminfo")
            })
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
