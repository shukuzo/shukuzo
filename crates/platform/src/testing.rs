//! What tests read of processes and sockets.

#[cfg(target_os = "macos")]
use std::ffi::{CString, OsString};
#[cfg(target_os = "linux")]
use std::io::Read as _;
use std::io::{self, Error};
use std::os::fd::{AsFd, AsRawFd as _};
#[cfg(target_os = "macos")]
use std::os::unix::ffi::OsStringExt as _;

#[cfg(target_os = "macos")]
use nix::spawn::{self, PosixSpawnAttr, PosixSpawnFileActions, PosixSpawnFlags};
#[cfg(target_os = "macos")]
use rustix::process::Resource;
use rustix::process::{self, Pid};
#[cfg(target_os = "linux")]
use rustix::process::{DumpableBehavior, Signal};

/// `_POSIX_SPAWN_DISABLE_ASLR` of `spawn_private.h`, by which debuggers start a program.
#[cfg(target_os = "macos")]
const DISABLE_ASLR: i32 = 0x0100;

/// The children of a process, none when it is gone.
pub fn children(parent: Pid) -> Vec<Pid> {
    cfg_select! {
        target_os = "linux" => {
            let mut children = Vec::new();
            for thread in std::fs::read_dir(file(parent, "task")).into_iter().flatten().flatten() {
                // reason: a thread that ended since has no children.
                let Ok(ids) = read(&thread.path().join("children")) else { continue };
                let ids = ids.split_ascii_whitespace();
                let ids = ids.map(|id| id.parse().expect("the kernel lists numbers"));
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

/// All processes below a process: its children, theirs, and so on.
pub fn descendants(root: Pid) -> Vec<Pid> {
    let mut found = children(root);
    let mut next = 0;
    // Bound: once for each process found.
    while let Some(&parent) = found.get(next) {
        found.extend(children(parent));
        next += 1;
    }
    found
}

/// The TCP ports that a process listens on.
pub fn listening(process: Pid) -> Vec<u16> {
    cfg_select! {
        target_os = "linux" => {
            let mut sockets = std::collections::BTreeSet::new();
            for entry in std::fs::read_dir(file(process, "fd")).expect("the process still lives") {
                // reason: a descriptor that the process closes after the listing names nothing.
                let link = match std::fs::read_link(entry.expect("the process still lives").path()) {
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    link => link.expect("a descriptor is a link"),
                };
                if let Some(inode) = link
                    .to_str()
                    .and_then(|link| link.strip_prefix("socket:["))
                    .and_then(|link| link.strip_suffix(']'))
                {
                    let _ = sockets.insert(String::from(inode));
                }
            }
            let mut ports = Vec::new();
            // `proc_net_tcp(5)`: the local address is the second column, the state the fourth, `0A`
            // for a listener, and the inode the tenth.
            for table in ["net/tcp", "net/tcp6"] {
                let rows = read(&file(process, table)).expect("the process still lives");
                for row in rows.lines().skip(1) {
                    let columns = row.split_ascii_whitespace().collect::<Vec<_>>();
                    let [_, local, _, "0A", _, _, _, _, _, inode, ..] = columns.as_slice() else {
                        continue;
                    };
                    // reason: a namespace-wide table can repeat a row when another listener changes
                    // between reads. Each descriptor inode is counted once.
                    if sockets.remove(*inode) {
                        let (_, port) = local.rsplit_once(':').expect("an address has a port");
                        ports.push(u16::from_str_radix(port, 16).expect("ports are hexadecimal"));
                    }
                }
            }
            ports
        }
        target_os = "macos" => {
            let listed = std::process::Command::new("/usr/sbin/lsof")
                .args(["-a", "-nP", "-iTCP", "-sTCP:LISTEN", "-Fn", "-p"])
                .arg(format!("{}", process.as_raw_pid()))
                .output()
                .expect("macOS has lsof");
            let listed = String::from_utf8(listed.stdout).expect("lsof escapes names");
            let addresses = listed.lines().filter_map(|line| line.strip_prefix('n'));
            let ports = addresses.filter_map(|name| name.rsplit_once(':'));
            ports.map(|(_, port)| port.parse().expect("lsof -P prints numbers")).collect()
        }
    }
}

/// Gives the programs that this process starts the same addresses each time.
///
/// macOS gives them to a program as it starts, and to all that it starts then, so there this
/// process starts its own program again.
pub fn fix_addresses() {
    cfg_select! {
        target_os = "linux" => {
            let fixed = libc::c_ulong::from(libc::ADDR_NO_RANDOMIZE.cast_unsigned());
            // SAFETY: the call takes a number and changes this process and its children alone.
            let before = unsafe { libc::personality(fixed) };
            assert_ne!(before, -1_i32, "{}", Error::last_os_error());
        }
        target_os = "macos" => {
            #[expect(deprecated, reason = "the replacement is a crate for this one function")]
            // SAFETY: the first image is the program, which stays loaded.
            let slide = unsafe { libc::_dyld_get_image_vmaddr_slide(0) };
            if slide == 0 {
                return;
            }
            let text = |text: OsString| CString::new(text.into_vec()).expect("it was a C string");
            #[expect(clippy::disallowed_methods, reason = "the program starts again as it did")]
            let (arguments, variables) = (std::env::args_os(), std::env::vars_os());
            let arguments: Vec<_> = arguments.map(text).collect();
            let variables: Vec<_> = variables
                .map(|(mut name, value)| {
                    name.push("=");
                    name.push(value);
                    text(name)
                })
                .collect();
            let program = arguments.first().expect("a test's first argument is its file");
            let flags = PosixSpawnFlags::from_bits_retain(libc::POSIX_SPAWN_SETEXEC | DISABLE_ASLR);
            let mut attributes = PosixSpawnAttr::init().expect("they take no memory of note");
            attributes.set_flags(flags).expect("every flag fits");
            let files = PosixSpawnFileActions::init().expect("they take no memory of note");
            let failed = spawn::posix_spawn(
                program.as_c_str(), &files, &attributes, &arguments, &variables,
            );
            // The call returns only when it fails.
            let _ = failed.expect("the program starts again");
        }
    }
}

/// How many threads a process has, or zero if it has ended.
pub fn threads(process: Pid) -> usize {
    cfg_select! {
        target_os = "linux" => {
            std::fs::read_dir(file(process, "task")).ok().map(Iterator::count).unwrap_or(0)
        }
        target_os = "macos" => {
            let Some(info) = try_task(process) else { return 0 };
            usize::try_from(info.pti_threadnum).expect("a process has some threads")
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
            let own = "a process knows its own state";
            process::dumpable_behavior().expect(own) == DumpableBehavior::NotDumpable
                && process::parent_process_death_signal().expect(own) == Some(Signal::KILL)
                && read(&file(process::getpid(), "oom_score_adj")).expect(own) == "1000\n"
        }
        target_os = "macos" => process::getrlimit(Resource::Core).current == Some(0),
    }
}

/// Whether none of [`crate::process::harden_child`] or [`crate::process::die_first`] hold yet.
pub fn is_unhardened() -> bool {
    cfg_select! {
        target_os = "linux" => {
            let own = "a process knows its own state";
            process::dumpable_behavior().expect(own) != DumpableBehavior::NotDumpable
                && process::parent_process_death_signal().expect(own) != Some(Signal::KILL)
                && read(&file(process::getpid(), "oom_score_adj")).expect(own) != "1000\n"
        }
        target_os = "macos" => process::getrlimit(Resource::Core).current != Some(0),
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

/// Which socket buffer sizes are held to values set by hand (`SO_BUF_LOCK`).
#[cfg(target_os = "linux")]
pub fn buffer_locks<S: AsFd>(socket: S) -> io::Result<u32> {
    crate::socket::get(socket.as_fd(), libc::SOL_SOCKET, crate::socket::SO_BUF_LOCK)
}

#[cfg(target_os = "linux")]
fn file(process: Pid, name: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(format!("/proc/{}/{name}", process.as_raw_pid()))
}

/// The table of some hundred thousand sockets, the longest file that [`read`] takes.
#[cfg(target_os = "linux")]
const MOST: u64 = 64 << 20;

/// What the kernel writes of a process.
#[cfg(target_os = "linux")]
fn read(file: &std::path::Path) -> io::Result<String> {
    let mut content = String::new();
    let length = std::fs::File::open(file)?.take(MOST).read_to_string(&mut content)?;
    assert!(u64::try_from(length).is_ok_and(|length| length < MOST), "{file:?} is too long");
    Ok(content)
}

#[cfg(target_os = "linux")]
fn status_bytes(process: Pid, key: &str) -> usize {
    let status = read(&file(process, "status")).expect("the process still lives");
    let mut counts = status.lines().filter_map(|line| line.strip_prefix(key));
    let count = counts.next().and_then(|count| count.split_ascii_whitespace().next());
    let kib: usize = count.expect("the kernel gives the count").parse().expect("it is a number");
    kib * 1024
}

#[cfg(target_os = "macos")]
fn try_task(process: Pid) -> Option<libc::proc_taskinfo> {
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
    if filled == size { Some(info) } else { None }
}

#[cfg(target_os = "macos")]
fn task(process: Pid) -> libc::proc_taskinfo {
    try_task(process).expect("the process still lives")
}
