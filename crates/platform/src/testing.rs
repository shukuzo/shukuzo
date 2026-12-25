//! What tests read of processes and sockets.

use std::io::{self, Error};
use std::os::fd::{AsFd, AsRawFd as _};

#[cfg(target_os = "macos")]
use rustix::process::Resource;
use rustix::process::{self, Pid};
#[cfg(target_os = "linux")]
use rustix::process::{DumpableBehavior, Signal};

/// The children of a process, none when it is gone.
pub fn children(parent: Pid) -> Vec<Pid> {
    cfg_select! {
        target_os = "linux" => {
            let mut children = Vec::new();
            for thread in std::fs::read_dir(file(parent, "task")).into_iter().flatten().flatten() {
                let ids =
                    std::fs::read_to_string(thread.path().join("children")).unwrap_or_default();
                let ids = ids.split_ascii_whitespace().map(|id| id.parse().unwrap());
                children.extend(ids.filter_map(Pid::from_raw));
            }
            children
        }
        target_os = "macos" => {
            let mut ids = [0_i32; 1024];
            let size = i32::try_from(size_of_val(&ids)).expect("the buffer is a few pages");
            let parent = parent.as_raw_pid();
            // SAFETY: the buffer has `size` writable bytes.
            let count =
                unsafe { libc::proc_listchildpids(parent, ids.as_mut_ptr().cast(), size) };
            ids.iter()
                .take(usize::try_from(count).unwrap_or(0))
                .filter_map(|id| Pid::from_raw(*id))
                .collect()
        }
    }
}

/// How many threads a process has.
pub fn threads(process: Pid) -> usize {
    cfg_select! {
        target_os = "linux" => std::fs::read_dir(file(process, "task")).unwrap().count(),
        target_os = "macos" => {
            usize::try_from(task(process).pti_threadnum).expect("a process has some threads")
        }
    }
}

/// What the kernel counts against `RLIMIT_DATA` for a process.
pub fn counted_bytes(process: Pid) -> usize {
    cfg_select! {
        target_os = "linux" => status_bytes(process, "VmData:"),
        target_os = "macos" => {
            let bytes = task(process).pti_virtual_size;
            usize::try_from(bytes).expect("the count fits the address space")
        }
    }
}

/// What the kernel counts against `RLIMIT_AS` for this process.
pub fn address_bytes() -> usize {
    cfg_select! {
        target_os = "linux" => status_bytes(process::getpid(), "VmSize:"),
        target_os = "macos" => counted_bytes(process::getpid()),
    }
}

/// Whether [`crate::process::harden_child`] and [`crate::process::die_first`] hold for this process.
pub fn is_hardened() -> bool {
    cfg_select! {
        target_os = "linux" => {
            process::dumpable_behavior().unwrap() == DumpableBehavior::NotDumpable
                && process::parent_process_death_signal().unwrap() == Some(Signal::KILL)
                && std::fs::read_to_string("/proc/self/oom_score_adj").unwrap().trim_ascii()
                    == "1000"
        }
        target_os = "macos" => process::getrlimit(Resource::Core).current == Some(0),
    }
}

/// Whether [`crate::process::enter_idle_class`] holds for the calling thread.
pub fn is_idle_class() -> bool {
    cfg_select! {
        target_os = "linux" => {
            // SAFETY: pid 0 names the calling process.
            unsafe { libc::sched_getscheduler(0) == libc::SCHED_IDLE }
        }
        target_os = "macos" => {
            let (mut class, mut below) = (libc::qos_class_t::QOS_CLASS_DEFAULT, 0_i32);
            // SAFETY: a thread can always name itself.
            let own = unsafe { libc::pthread_self() };
            // SAFETY: the calling thread lives, and both pointers can be written.
            let status = unsafe {
                libc::pthread_get_qos_class_np(own, &raw mut class, &raw mut below)
            };
            assert_eq!(status, 0_i32, "the class of the calling thread");
            process::getpriority_process(None).expect("a process knows its own nice value")
                == crate::process::IDLE_NICE
                && matches!(class, libc::qos_class_t::QOS_CLASS_UNSPECIFIED)
        }
    }
}

/// What [`crate::socket::limit_unsent`] set for a socket.
pub fn unsent_limit<S: AsFd>(socket: S) -> io::Result<u32> {
    let mut bytes: u32 = 0;
    let mut size = libc::socklen_t::try_from(size_of::<u32>()).expect("four bytes are few");
    // SAFETY: the option is a number of `size` bytes, which `bytes` holds.
    let status = unsafe {
        libc::getsockopt(
            socket.as_fd().as_raw_fd(),
            libc::IPPROTO_TCP,
            crate::socket::TCP_NOTSENT_LOWAT,
            (&raw mut bytes).cast(),
            &raw mut size,
        )
    };
    if status == 0_i32 { Ok(bytes) } else { Err(Error::last_os_error()) }
}

#[cfg(target_os = "linux")]
fn file(process: Pid, name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("/proc/{}/{name}", process.as_raw_pid()))
}

#[cfg(target_os = "linux")]
fn status_bytes(process: Pid, key: &str) -> usize {
    let status = std::fs::read_to_string(file(process, "status")).unwrap();
    let line = status.lines().find(|line| line.starts_with(key)).unwrap();
    let kib: usize = line.split_ascii_whitespace().nth(1).unwrap().parse().unwrap();
    kib * 1024
}

#[cfg(target_os = "macos")]
fn task(process: Pid) -> libc::proc_taskinfo {
    let mut info = libc::proc_taskinfo::default();
    let size = i32::try_from(size_of::<libc::proc_taskinfo>()).expect("the buffer is small");
    // SAFETY: the buffer has `size` writable bytes.
    let filled = unsafe {
        libc::proc_pidinfo(
            process.as_raw_pid(),
            libc::PROC_PIDTASKINFO,
            0,
            (&raw mut info).cast(),
            size,
        )
    };
    assert_eq!(filled, size, "{process:?}: {}", Error::last_os_error());
    info
}
