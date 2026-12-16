//! The user-space instructions the calling thread has retired, read from the operating system.
//! The interfaces are C calls, so this module holds the crate's only `unsafe`.

#[cfg(any(target_os = "macos", target_os = "linux"))]
use nix::libc;
use std::io;

/// The user-space instructions of the subject's thread and every thread started after its
/// first read, which the subject's thread makes before its benchmarks start any. Also returns
/// the number of reads made once the instruction counters are open.
#[cfg(target_os = "linux")]
pub(crate) fn subject() -> io::Result<(u64, u64)> {
    thread_local! {
        static COUNTERS: Result<Vec<std::fs::File>, String> =
            open().map_err(|error| error.to_string());
    }
    COUNTERS.with(read)
}

#[cfg(target_os = "linux")]
fn read(counters: &Result<Vec<std::fs::File>, String>) -> io::Result<(u64, u64)> {
    let counters = counters.as_ref().map_err(|error| io::Error::other(error.clone()))?;
    let instructions = counters.iter().try_fold(0, |sum, mut counter| {
        let mut value = [0; 8];
        if io::Read::read(&mut counter, &mut value)? != value.len() {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "instruction counter"));
        }
        Ok(sum + u64::from_ne_bytes(value))
    })?;
    Ok((instructions, counters.len() as u64))
}

/// A `PERF_COUNT_HW_INSTRUCTIONS` counter of the calling thread on each core PMU, user space
/// only, which an unprivileged process may open at the kernel's default
/// `perf_event_paranoid` of 2. The core PMUs are those `is_pmu_core` in the kernel's
/// tools/perf/util/pmu.c names: `cpu` on x86, or each entry with a `cpus` file on hybrid x86
/// (`cpu_core`, `cpu_atom`) and Arm (one per core type). An event binds to one PMU, which on
/// a hybrid CPU counts only on its own cores, so the counters sum.
/// With `inherit`, each counter also counts every thread the calling thread, or a thread so
/// counted, starts after it opens, and reads as their sum.
#[cfg(target_os = "linux")]
fn open() -> io::Result<Vec<std::fs::File>> {
    let mut counters = Vec::new();
    for pmu in std::fs::read_dir("/sys/bus/event_source/devices")? {
        let pmu = pmu?.path();
        if !(pmu.ends_with("cpu") || pmu.join("cpus").try_exists()?) {
            continue;
        }
        let kind: u64 =
            std::fs::read_to_string(pmu.join("type"))?.trim().parse().map_err(io::Error::other)?;
        // A perf_event_attr of PERF_ATTR_SIZE_VER8 (136) bytes: type PERF_TYPE_HARDWARE (0)
        // and size in the first word; config PERF_COUNT_HW_INSTRUCTIONS (1) with the PMU's
        // type in bits 32-63 (PERF_PMU_TYPE_SHIFT, include/uapi/linux/perf_event.h); in the
        // flags word `inherit` (bit 1), `pinned` (bit 2), `exclude_kernel` (bit 5) and
        // `exclude_hv` (bit 6).
        let mut attr = [0_u64; 17];
        attr[0] = 136 << 32;
        attr[1] = (kind << 32) | 1;
        attr[5] = (1 << 1) | (1 << 2) | (1 << 5) | (1 << 6);
        // SAFETY: `attr` is a live perf_event_attr; pid 0 and cpu -1 count the calling
        // thread on every CPU.
        let fd = unsafe { libc::syscall(libc::SYS_perf_event_open, attr.as_ptr(), 0, -1, -1, 0) };
        if fd < 0 {
            let error = io::Error::last_os_error();
            return Err(io::Error::new(error.kind(), format!("perf_event_open: {error}")));
        }
        let fd = i32::try_from(fd).map_err(io::Error::other)?;
        // SAFETY: a successful perf_event_open returns a new descriptor the caller owns.
        counters.push(unsafe { std::os::fd::FromRawFd::from_raw_fd(fd) });
    }
    if counters.is_empty() {
        Err(io::Error::new(io::ErrorKind::NotFound, "the kernel lists no core PMU"))
    } else {
        Ok(counters)
    }
}

/// The process's instructions from `proc_pid_rusage`, which the macOS kernel sums over every
/// thread of the process; the subject's threads are the process's while it runs.
#[cfg(target_os = "macos")]
pub(crate) fn subject() -> io::Result<(u64, u64)> {
    let mut usage = core::mem::MaybeUninit::<libc::rusage_info_v4>::zeroed();
    // SAFETY: `getpid` has no preconditions.
    let process = unsafe { libc::getpid() };
    // SAFETY: `process` is our PID and `usage` holds the requested RUSAGE_INFO_V4.
    let status =
        unsafe { libc::proc_pid_rusage(process, libc::RUSAGE_INFO_V4, usage.as_mut_ptr().cast()) };
    if status != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: a successful proc_pid_rusage filled `usage`.
    match unsafe { usage.assume_init() }.ri_instructions {
        // reason: a kernel without instruction counters, as in a virtual machine, reports
        // none for a process that has run.
        0 => Err(io::Error::from(io::ErrorKind::Unsupported)),
        instructions => Ok((instructions, 0)),
    }
}

#[cfg(not(any(target_os = "macos", target_os = "linux")))]
pub(crate) fn subject() -> io::Result<(u64, u64)> {
    Err(io::Error::from(io::ErrorKind::Unsupported))
}
