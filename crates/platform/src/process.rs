//! What a process is made of, how it runs, and how it ends.

use core::ffi::CStr;
use std::io::{self, Error};
#[cfg(target_os = "linux")]
use std::io::{ErrorKind, Write as _};
#[cfg(target_os = "macos")]
use std::os::unix::fs::MetadataExt as _;
use std::path::PathBuf;

use rustix::process::{self, Pid};
#[cfg(target_os = "linux")]
use rustix::process::{DumpableBehavior, Signal};
#[cfg(target_os = "macos")]
use rustix::process::{Resource, Rlimit};

/// The nice value of a thread that yields to all others.
pub const MAX_NICE: i32 = 19;

/// The weakest nice value, one past what Linux takes.
#[cfg(target_os = "macos")]
pub(crate) const IDLE_NICE: i32 = 20;

/// The priority of a thread that nobody lowered.
#[cfg(target_os = "macos")]
const DEFAULT_PRIORITY: i32 = 31;

/// The file of the running program, to take at its start: it never names one that replaced it.
#[cfg(target_os = "linux")]
#[expect(clippy::unnecessary_wraps, reason = "macOS can lose the file before the same call")]
pub fn own_image() -> io::Result<PathBuf> {
    Ok(PathBuf::from("/proc/self/exe"))
}

/// The file of the running program, to take at its start: it never names one that replaced it.
#[cfg(target_os = "macos")]
pub fn own_image() -> io::Result<PathBuf> {
    #[expect(clippy::disallowed_methods, reason = "macOS names the file of a program nowhere else")]
    let file = std::env::current_exe()?.metadata()?;
    Ok(PathBuf::from(format!("/.vol/{}/{}", file.dev(), file.ino())))
}

/// Names the calling thread. On Linux that names the process too when it is the only one.
pub fn name(name: &CStr) -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => Ok(rustix::thread::set_name(name)?),
        target_os = "macos" => {
            // SAFETY: the string ends in a zero byte.
            match unsafe { libc::pthread_setname_np(name.as_ptr()) } {
                0_i32 => Ok(()),
                error => Err(Error::from_raw_os_error(error)),
            }
        }
    }
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
    // In the `libc` crate it returns no null, which it does when no hook was there.
    fn pthread_introspection_hook_install(
        hook: libc::pthread_introspection_hook_t,
    ) -> Option<libc::pthread_introspection_hook_t>;
}

/// What a thread does before its own code.
pub trait Begin: Sized {
    /// Does it on the calling thread.
    fn begin();

    /// Has every thread begin so from now on, and returns whether the system does that. Only macOS
    /// can.
    fn begin_threads() -> bool {
        cfg_select! {
            target_os = "linux" => false,
            target_os = "macos" => {
                // SAFETY: `observe` takes all that the system tells of a thread, at any time.
                let _ = unsafe { pthread_introspection_hook_install(observe::<Self>) };
                true
            }
        }
    }
}

#[cfg(target_os = "macos")]
extern "C" fn observe<B: Begin>(
    event: libc::c_uint,
    _thread: libc::pthread_t,
    _stack: *mut libc::c_void,
    _bytes: usize,
) {
    if event == libc::PTHREAD_INTROSPECTION_THREAD_START {
        B::begin();
    }
}

/// What a thread with a stack of `stack` bytes maps. macOS counts its guard pages, the stack for
/// its signals and the allocator's state of it, about 244 KiB together.
#[must_use]
pub const fn thread_bytes(stack: usize) -> usize {
    if cfg!(target_os = "macos") { stack + (256 << 10) } else { stack }
}

/// The nice value of the calling thread. On macOS that is its process's own, and what the thread is
/// lowered by.
pub fn thread_nice() -> io::Result<i32> {
    cfg_select! {
        target_os = "linux" => Ok(process::getpriority_process(None)?),
        target_os = "macos" => {
            let (_, thread) = schedule()?;
            Ok(process::getpriority_process(None)? + (DEFAULT_PRIORITY - thread.sched_priority).max(0))
        }
    }
}

/// Sets the nice value of the calling thread. The threads it starts later take it over on Linux,
/// and have their process's own on macOS.
pub fn renice_thread(nice: i32) -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => Ok(process::setpriority_process(None, nice)?),
        target_os = "macos" => {
            let lowered = nice.min(MAX_NICE) - process::getpriority_process(None)?;
            prioritize_thread(DEFAULT_PRIORITY - lowered.clamp(0, DEFAULT_PRIORITY))
        }
    }
}

/// Applies the starter's `nice` value to a newly started thread. Only on Linux does a thread start
/// with the nice value of its starter.
pub fn keep_nice(nice: i32) {
    renice_thread(nice).expect("a thread can keep its priority");
}

/// Runs the process's only thread on what others leave of a processor. On macOS it takes some
/// hundredths more.
pub fn enter_idle_class() -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => {
            let param = libc::sched_param { sched_priority: 0 };
            // SAFETY: pid 0 names the calling process, and `param` is what the class takes.
            match unsafe { libc::sched_setscheduler(0, libc::SCHED_IDLE, &raw const param) } {
                0_i32 => Ok(()),
                _ => Err(Error::last_os_error()),
            }
        }
        target_os = "macos" => {
            process::setpriority_process(None, IDLE_NICE)?;
            prioritize_thread(DEFAULT_PRIORITY)
        }
    }
}

/// Sets the calling thread's priority, from which the kernel takes the process's nice value.
///
/// Every thread starts in a quality-of-service class, where that value does nothing. This ends it.
#[cfg(target_os = "macos")]
fn prioritize_thread(priority: i32) -> io::Result<()> {
    let (policy, mut thread) = schedule()?;
    thread.sched_priority = priority;
    // SAFETY: a thread can always name itself.
    let own = unsafe { libc::pthread_self() };
    // SAFETY: the calling thread lives, and `thread` is a valid parameter.
    match unsafe { libc::pthread_setschedparam(own, policy, &raw const thread) } {
        0_i32 => Ok(()),
        error => Err(Error::from_raw_os_error(error)),
    }
}

/// The policy and priority of the calling thread.
#[cfg(target_os = "macos")]
fn schedule() -> io::Result<(i32, libc::sched_param)> {
    let mut policy: i32 = 0;
    #[expect(clippy::disallowed_types, reason = "only the kernel can fill the private fields")]
    let mut thread = core::mem::MaybeUninit::<libc::sched_param>::uninit();
    // SAFETY: a thread can always name itself.
    let own = unsafe { libc::pthread_self() };
    // SAFETY: the calling thread lives, and both pointers can be written.
    let status = unsafe { libc::pthread_getschedparam(own, &raw mut policy, thread.as_mut_ptr()) };
    if status != 0_i32 {
        return Err(Error::from_raw_os_error(status));
    }
    // SAFETY: the call filled `thread`.
    Ok((policy, unsafe { thread.assume_init() }))
}

/// Makes the process the first one that the kernel kills when memory runs out.
///
/// Call it before [`harden_child`], which gives the process's files to root.
#[cfg(target_os = "linux")]
pub fn die_first() -> io::Result<()> {
    std::fs::File::options().write(true).open("/proc/self/oom_score_adj")?.write_all(b"1000")
}

/// Does nothing: macOS lets no process say that it is the first one to kill.
#[cfg(target_os = "macos")]
#[expect(clippy::unnecessary_wraps, reason = "Linux can refuse the same call")]
pub fn die_first() -> io::Result<()> {
    Ok(())
}

/// Hides the memory of a child from other processes, and on Linux ends it with `parent`.
///
/// On macOS no other user's process can read it anyway, so only core files are left to refuse. There
/// a child has to end by itself with its parent, or by the signal of its process group.
pub fn harden_child(parent: Pid) -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => {
            process::set_dumpable_behavior(DumpableBehavior::NotDumpable)?;
            process::set_parent_process_death_signal(Some(Signal::KILL))?;
            if process::getppid() != Some(parent) {
                return Err(Error::from(ErrorKind::BrokenPipe));
            }
            Ok(())
        }
        target_os = "macos" => {
            let _ = parent;
            let limit = process::getrlimit(Resource::Core);
            let limit = Rlimit { current: Some(0), maximum: limit.maximum };
            Ok(process::setrlimit(Resource::Core, limit)?)
        }
    }
}

/// Has the kernel give this process and its children no huge pages, so that nothing need refuse
/// them for each mapping.
#[cfg(target_os = "linux")]
pub fn refuse_huge_pages() -> io::Result<()> {
    // SAFETY: the call takes numbers alone.
    match unsafe { libc::prctl(libc::PR_SET_THP_DISABLE, 1_u64, 0_u64, 0_u64, 0_u64) } {
        0_i32 => Ok(()),
        _ => Err(Error::last_os_error()),
    }
}

/// Does nothing: macOS has no huge pages to refuse.
#[cfg(target_os = "macos")]
#[expect(clippy::unnecessary_wraps, reason = "Linux can refuse the same call")]
pub fn refuse_huge_pages() -> io::Result<()> {
    Ok(())
}

/// Where the stack ended when a signal came.
///
/// # Safety
///
/// `context` must be the one that the kernel gave to the signal's handler, which still runs.
pub unsafe fn stack_pointer(context: *const libc::ucontext_t) -> Option<usize> {
    cfg_select! {
        all(target_os = "linux", target_arch = "x86_64") => {
            let index = usize::try_from(libc::REG_RSP).ok()?;
            // SAFETY: the caller has it from the kernel.
            let registers = unsafe { &(*context).uc_mcontext.gregs };
            usize::try_from(registers.get(index)?.cast_unsigned()).ok()
        }
        all(target_os = "linux", target_arch = "aarch64") => {
            // SAFETY: the caller has it from the kernel.
            usize::try_from(unsafe { (*context).uc_mcontext.sp }).ok()
        }
        all(target_os = "macos", target_arch = "x86_64") => {
            // SAFETY: the caller has it from the kernel.
            let registers = unsafe { (*context).uc_mcontext };
            // SAFETY: the kernel filled the registers that its context points to.
            usize::try_from(unsafe { (*registers).__ss.__rsp }).ok()
        }
        all(target_os = "macos", target_arch = "aarch64") => {
            // SAFETY: the caller has it from the kernel.
            let registers = unsafe { (*context).uc_mcontext };
            // SAFETY: the kernel filled the registers that its context points to.
            usize::try_from(unsafe { (*registers).__ss.__sp }).ok()
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "macos")]
    #[test]
    fn elevated_thread_priority_still_reports_process_nice_and_lowers_children() {
        #[expect(
            clippy::disallowed_methods,
            reason = "isolate elevated thread priority to a child thread"
        )]
        std::thread::spawn(|| {
            crate::process::prioritize_thread(47_i32).unwrap();
            assert_eq!(crate::process::schedule().unwrap().1.sched_priority, 47_i32);
            let process_nice = rustix::process::getpriority_process(None).unwrap();
            assert_eq!(crate::process::thread_nice().unwrap(), process_nice);
            let lowered = (process_nice + 10_i32).min(crate::process::MAX_NICE);
            crate::process::renice_thread(lowered).unwrap();
            assert_eq!(crate::process::thread_nice().unwrap(), lowered);
            assert_eq!(
                crate::process::schedule().unwrap().1.sched_priority,
                crate::process::DEFAULT_PRIORITY
                    - (lowered - process_nice).clamp(0_i32, crate::process::DEFAULT_PRIORITY)
            );
        })
        .join()
        .unwrap();
    }
}
