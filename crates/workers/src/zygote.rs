//! The single-threaded parent declares once. Only it signals and reaps its children.

#[cfg(target_os = "linux")]
use core::ffi::c_void;
#[cfg(target_os = "linux")]
use core::ptr;
#[cfg(target_os = "linux")]
use core::sync::atomic::{AtomicUsize, Ordering};
#[cfg(target_os = "linux")]
use std::fs::File;
use std::io::{self, Error, ErrorKind};
#[cfg(target_os = "linux")]
use std::io::{Read as _, Write as _};
#[cfg(target_os = "linux")]
use std::os::fd::{AsFd as _, AsRawFd as _, RawFd};
use std::os::unix::net::UnixStream;

#[cfg(target_os = "linux")]
use rustix::event::{self, PollFd, PollFlags};
#[cfg(target_os = "linux")]
use rustix::fs::{self, Dir, Mode, OFlags};
#[cfg(target_os = "linux")]
use rustix::io::Errno;
#[cfg(target_os = "linux")]
use rustix::mm::{self, MapFlags, ProtFlags};
#[cfg(target_os = "linux")]
use rustix::process::{self, Pid, Resource, Rlimit, Signal, WaitOptions};
#[cfg(target_os = "linux")]
use rustix::stdio;
#[cfg(target_os = "linux")]
use signal_hook::low_level;

#[cfg(target_os = "linux")]
use crate::control::{self, Command};

/// The inherited control socket occupies standard input in the new process.
pub const SOCKET: &str = "SHUKUZO_ZYGOTE_FD";

/// Exit status reserved for a worker whose stack hit the kernel guard page.
pub const EXIT_STACK: i32 = 76;

pub(crate) const QUERY: &str = "SHUKUZO_QUERY_BYTES";
pub(crate) const STACK: &str = "SHUKUZO_QUERY_STACK";
pub(crate) const BUDGET: &str = "SHUKUZO_QUERY_BUDGET";

/// The worker failed to install its inherited process policy.
#[cfg(target_os = "linux")]
const EXIT_SETUP: i32 = 71;

/// Chunk size for draining the `SIGCHLD` self-pipe.
#[cfg(target_os = "linux")]
const NOTIFICATIONS: usize = 256;

/// Alternate signal stack size for recognizing stack guard-page faults.
#[cfg(target_os = "linux")]
const ALT_STACK_BYTES: usize = 256 << 10;

/// Main-stack cushion pre-faulted before freeze so normal recursive planning stays within the
/// frozen image without growing `VmStk`.
#[cfg(target_os = "linux")]
const WARM_STACK_BYTES: usize = 1 << 20;

/// Per-frame size used by [`warm_stack`], strictly below Clippy's large-array limit.
#[cfg(target_os = "linux")]
const WARM_STACK_FRAME_BYTES: usize = 8 << 10;

#[cfg(target_os = "linux")]
struct Depth(usize);

#[cfg(target_os = "linux")]
impl Depth {
    fn descend(self) -> Option<Self> {
        self.0.checked_sub(1).map(Self)
    }
}

#[cfg(target_os = "linux")]
// reason: barrier so each 8 KiB stack frame stays distinct while pre-faulting the main stack.
#[inline(never)]
fn warm_stack(depth: Depth) {
    let Some(next) = depth.descend() else { return };
    let mut buffer = [0_u8; WARM_STACK_FRAME_BYTES];
    let page = rustix::param::page_size();
    let mut offset = 0;
    // Bound: advances by `page` (>= 4096) until every page of this 8 KiB stack frame is touched.
    while offset < buffer.len() {
        // SAFETY: `offset < buffer.len()`, so `add(offset)` stays inside `buffer`.
        let slot = unsafe { buffer.as_mut_ptr().add(offset) };
        // SAFETY: `slot` points to valid writable stack storage inside `buffer`.
        unsafe { ptr::write_volatile(slot, 1) };
        offset = offset.saturating_add(page);
    }
    warm_stack(next);
    // SAFETY: reading after the recursion prevents tail-call reuse of this stack frame.
    let _ = unsafe { ptr::read_volatile(buffer.as_ptr()) };
}

#[cfg(target_os = "linux")]
#[expect(
    clippy::disallowed_types,
    reason = "cached once on the single-threaded zygote for async-signal-safe fault checks"
)]
static PAGE_BYTES: AtomicUsize = AtomicUsize::new(4096);

#[cfg(target_os = "linux")]
fn extract_sp(uc: &libc::ucontext_t) -> Option<usize> {
    cfg_select! {
        target_arch = "x86_64" => {
            let index = usize::try_from(libc::REG_RSP).ok()?;
            let reg = *uc.uc_mcontext.gregs.get(index)?;
            usize::try_from(reg.cast_unsigned()).ok()
        }
        target_arch = "aarch64" => {
            usize::try_from(uc.uc_mcontext.sp).ok()
        }
        _ => None,
    }
}

/// Checks whether a signal delivered with `info` and `context` hit the stack guard page.
///
/// # Safety
///
/// `info` and `context` must be the pointers supplied by the kernel for `SA_SIGINFO` delivery.
#[cfg(target_os = "linux")]
unsafe fn is_stack_guard_fault(info: *const libc::siginfo_t, context: *const c_void) -> bool {
    if info.is_null() || context.is_null() {
        return false;
    }
    // SAFETY: the kernel passes a valid `siginfo_t` for `SA_SIGINFO` delivery.
    let info_ref = unsafe { &*info };
    // SAFETY: `si_addr` is valid for `SIGSEGV` signal info records.
    let addr = unsafe { info_ref.si_addr() }.addr();
    // SAFETY: the kernel supplies a valid `ucontext_t` for `SA_SIGINFO` delivery.
    let uc = unsafe { &*context.cast::<libc::ucontext_t>() };
    let Some(sp) = extract_sp(uc) else { return false };
    // reason: cached once before installing the handler on the single-threaded process.
    let page = PAGE_BYTES.load(Ordering::Relaxed);
    addr.abs_diff(sp) <= page
}

#[cfg(target_os = "linux")]
extern "C" fn stack_fault(signum: libc::c_int, info: *mut libc::siginfo_t, context: *mut c_void) {
    // SAFETY: `info` and `context` are supplied directly by the kernel for `SA_SIGINFO`.
    if unsafe { is_stack_guard_fault(info.cast_const(), context.cast_const()) } {
        // SAFETY: `_exit` is async-signal-safe and exits without touching the main stack.
        unsafe { libc::_exit(EXIT_STACK) }
    }
    // SAFETY: restoring `SIG_DFL` is async-signal-safe; returning re-executes the faulting
    // instruction so the kernel terminates the worker with the original signal.
    let _ = unsafe { libc::signal(signum, libc::SIG_DFL) };
}

#[cfg(target_os = "linux")]
fn arm_altstack(buffer: &mut [u8]) -> io::Result<()> {
    let stack = libc::stack_t {
        ss_sp: buffer.as_mut_ptr().cast::<c_void>(),
        ss_flags: 0,
        ss_size: buffer.len(),
    };
    // SAFETY: `buffer` is owned writable storage kept alive until `_exit`.
    if unsafe { libc::sigaltstack(&raw const stack, ptr::null_mut()) } != 0_i32 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn install_signal(signum: libc::c_int, action: &libc::sigaction) -> io::Result<()> {
    // SAFETY: `action` points to a valid `libc::sigaction` with an async-signal-safe handler.
    if unsafe { libc::sigaction(signum, action, ptr::null_mut()) } != 0_i32 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn install_stack_handler() -> io::Result<Box<[u8]>> {
    // reason: cached once on the single-threaded zygote before any signal handler runs.
    PAGE_BYTES.store(rustix::param::page_size(), Ordering::Relaxed);
    let mut buffer = vec![0_u8; ALT_STACK_BYTES].into_boxed_slice();
    arm_altstack(&mut buffer)?;
    #[expect(
        clippy::disallowed_types,
        reason = "libc::sigaction requires zeroed storage before sigemptyset initializes sa_mask"
    )]
    let mut raw_action = core::mem::MaybeUninit::<libc::sigaction>::zeroed();
    // SAFETY: `libc::sigaction` is a C struct valid when zeroed before `sigemptyset`.
    let action = unsafe { raw_action.assume_init_mut() };
    let handler: extern "C" fn(libc::c_int, *mut libc::siginfo_t, *mut c_void) = stack_fault;
    #[expect(
        clippy::as_conversions,
        reason = "libc::sigaction takes the SA_SIGINFO handler address via pointer::addr"
    )]
    let handler_ptr = handler as *const c_void;
    action.sa_sigaction = handler_ptr.addr();
    action.sa_flags = libc::SA_SIGINFO | libc::SA_ONSTACK;
    // SAFETY: `action.sa_mask` is valid writable storage for `sigemptyset`.
    if unsafe { libc::sigemptyset(&raw mut action.sa_mask) } != 0_i32 {
        return Err(Error::last_os_error());
    }
    install_signal(libc::SIGSEGV, action)?;
    Ok(buffer)
}

#[cfg(target_os = "linux")]
pub(crate) fn name_process(name: &core::ffi::CStr) -> io::Result<()> {
    // SAFETY: `PR_SET_NAME` takes a NUL-terminated string pointer and copies up to 16 bytes.
    let status = unsafe { libc::prctl(libc::PR_SET_NAME, name.as_ptr(), 0, 0, 0) };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn ignore_stop_signals() -> io::Result<()> {
    for signum in [libc::SIGTERM, libc::SIGINT] {
        // SAFETY: `SIG_IGN` is a valid signal disposition requiring no handler pointer.
        if unsafe { libc::signal(signum, libc::SIG_IGN) } == libc::SIG_ERR {
            return Err(Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn apply_rlimit(resource: Resource, soft: usize, hard: usize) -> io::Result<()> {
    let current = Some(u64::try_from(soft).map_err(Error::other)?);
    let maximum = Some(u64::try_from(hard).map_err(Error::other)?);
    Ok(process::setrlimit(resource, Rlimit { current, maximum })?)
}

#[cfg(target_os = "linux")]
pub(crate) fn read_env_usize(name: &str) -> io::Result<usize> {
    #[expect(clippy::disallowed_methods, reason = "the node passes its limits before startup")]
    let text = std::env::var(name).map_err(|error| Error::other(format!("{name}: {error}")))?;
    text.parse().map_err(|error| Error::other(format!("{name}: {error}")))
}

#[cfg(target_os = "linux")]
pub(crate) fn close_inherited() -> io::Result<()> {
    let mut descriptors = Dir::new(File::open("/proc/self/fd")?)?;
    let directory = descriptors.fd()?.as_raw_fd();
    for entry in &mut descriptors {
        let entry = entry?;
        let name = entry.file_name().to_str().map_err(Error::other)?;
        if let Ok(fd) = name.parse::<i32>()
            && fd > libc::STDERR_FILENO
            && fd != directory
        {
            // SAFETY: before opening any other files in the fresh executable, only the
            // directory and the standard streams have owners. No other thread can reuse an fd.
            unsafe { rustix::io::close(fd) }
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn map_probe(query_bytes: usize) -> io::Result<()> {
    let size = query_bytes + rustix::param::page_size();
    let protection = ProtFlags::READ | ProtFlags::WRITE;
    // SAFETY: the kernel chooses an unused address for a private anonymous mapping.
    match unsafe { mm::mmap_anonymous(ptr::null_mut(), size, protection, MapFlags::PRIVATE) } {
        Err(Errno::NOMEM) => Ok(()),
        Err(error) => Err(Error::from(error)),
        Ok(address) => {
            // SAFETY: this is the whole mapping just obtained and no reference was made.
            unsafe { mm::munmap(address, size) }?;
            Err(Error::other("the kernel did not enforce RLIMIT_DATA"))
        }
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn apply_scheduling_and_oom() -> io::Result<()> {
    let param = libc::sched_param { sched_priority: 0 };
    // SAFETY: pid 0 targets the calling process; param is a valid sched_param for SCHED_IDLE.
    let status = unsafe { libc::sched_setscheduler(0, libc::SCHED_IDLE, &raw const param) };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    File::options().write(true).open("/proc/self/oom_score_adj")?.write_all(b"1000")?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn redirect_output() -> io::Result<()> {
    let null = fs::open(c"/dev/null", OFlags::WRONLY | OFlags::CLOEXEC, Mode::empty())?;
    stdio::dup2_stdout(&null)?;
    stdio::dup2_stderr(&null)?;
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) fn harden_child(parent: Pid) -> io::Result<()> {
    // SAFETY: PR_SET_DUMPABLE takes an integer flag and sets only the calling process.
    let status = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    process::set_parent_process_death_signal(Some(Signal::KILL))?;
    if process::getppid() != Some(parent) {
        return Err(Error::from(ErrorKind::BrokenPipe));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn write_node(node: &mut UnixStream, bytes: &[u8]) -> io::Result<bool> {
    match node.write_all(bytes) {
        Ok(()) => Ok(true),
        Err(error)
            if matches!(error.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset) =>
        {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
fn declare<T, E: core::fmt::Display>(
    load: fn(UnixStream) -> Result<T, E>,
    socket: UnixStream,
    grants: UnixStream,
) -> io::Result<(T, Box<[u8]>)> {
    let query = read_env_usize(QUERY)?;
    let stack = read_env_usize(STACK)?;
    apply_rlimit(Resource::Data, query, read_env_usize(BUDGET)?)?;
    apply_rlimit(Resource::Stack, stack, stack)?;
    apply_scheduling_and_oom()?;
    map_probe(query)?;
    shukuzo_allocator::install(grants, query)?;
    let altstack = install_stack_handler()?;
    let declaration = load(socket).map_err(|error| Error::other(format!("{error}")))?;
    let warm_bytes = WARM_STACK_BYTES.min(stack / 4);
    warm_stack(Depth(warm_bytes / WARM_STACK_FRAME_BYTES));
    Ok((declaration, altstack))
}

#[cfg(target_os = "linux")]
fn ready(node: &mut UnixStream) -> io::Result<bool> {
    let image = u64::try_from(shukuzo_allocator::freeze()?).map_err(Error::other)?;
    write_node(node, &image.to_le_bytes())
}

#[cfg(target_os = "linux")]
fn prepare_child(
    parent: Pid,
    exits_write: RawFd,
    grants: UnixStream,
) -> io::Result<Option<UnixStream>> {
    name_process(c"shukuzo-worker")?;
    redirect_output()?;
    harden_child(parent)?;
    // SAFETY: reset SIGCHLD before closing the child's self-pipe descriptor.
    let _ = unsafe { libc::signal(libc::SIGCHLD, libc::SIG_DFL) };
    // SAFETY: only the child closes its inherited copy of this descriptor.
    unsafe { rustix::io::close(exits_write) };
    let Some(calls) = control::receive_fd(grants.as_fd())? else { return Ok(None) };
    shukuzo_allocator::arm(grants)?;
    Ok(Some(calls))
}

#[cfg(target_os = "linux")]
struct Children {
    node: UnixStream,
    exits: UnixStream,
    exits_write: RawFd,
    #[expect(dead_code, reason = "keeps the inherited sigaltstack buffer mapped until child exit")]
    altstack: Box<[u8]>,
    slots: Vec<Option<Pid>>,
}

#[cfg(target_os = "linux")]
fn drain_notifications(exits: &mut UnixStream) -> io::Result<()> {
    let mut buffer = [0_u8; NOTIFICATIONS];
    // Bound: reads pending signal-pipe bytes in chunks until the non-blocking socket is empty.
    loop {
        match exits.read(&mut buffer) {
            Ok(0) => return Ok(()),
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
            Err(error) => return Err(error),
        }
    }
}

#[cfg(target_os = "linux")]
impl Children {
    fn reap(&mut self) -> io::Result<bool> {
        drain_notifications(&mut self.exits)?;
        // Bound: each pass reaps one child, ending when none has exited.
        loop {
            let (pid, status) =
                match rustix::io::retry_on_intr(|| process::wait(WaitOptions::NOHANG)) {
                    Ok(Some(child)) => child,
                    Ok(None) | Err(Errno::CHILD) => return Ok(true),
                    Err(error) => return Err(Error::from(error)),
                };
            let (index, child) = self
                .slots
                .iter_mut()
                .enumerate()
                .find(|(_, child)| **child == Some(pid))
                .ok_or(ErrorKind::InvalidData)?;
            *child = None;
            let [s0, s1, s2, s3] = u32::try_from(index).map_err(Error::other)?.to_le_bytes();
            let [w0, w1, w2, w3] = status.as_raw().to_le_bytes();
            if !write_node(&mut self.node, &[s0, s1, s2, s3, w0, w1, w2, w3])? {
                return Ok(false);
            }
        }
    }

    fn child<T, E>(
        self,
        parent: Pid,
        grants: UnixStream,
        declaration: T,
        serve: fn(T, UnixStream) -> Result<(), E>,
    ) -> ! {
        drop(self.node);
        drop(self.exits);
        let status = match prepare_child(parent, self.exits_write, grants) {
            Ok(Some(socket)) => i32::from(serve(declaration, socket).is_err()),
            Ok(None) => 0_i32,
            Err(_) => EXIT_SETUP,
        };
        // SAFETY: _exit ends only the child without running inherited destructors.
        unsafe { libc::_exit(status) }
    }

    fn run<T, E>(
        mut self,
        declaration: T,
        serve: fn(T, UnixStream) -> Result<(), E>,
    ) -> io::Result<()> {
        let parent = process::getpid();
        // Bound: each turn consumes a command or child notifications up to control EOF.
        loop {
            let mut pipes =
                [PollFd::new(&self.node, PollFlags::IN), PollFd::new(&self.exits, PollFlags::IN)];
            let _ = rustix::io::retry_on_intr(|| event::poll(&mut pipes, None))?;
            if !pipes[1].revents().is_empty() {
                if !self.reap()? {
                    return Ok(());
                }
                continue;
            }
            let (slot, command) = match control::receive(&self.node) {
                Err(error)
                    if matches!(
                        error.kind(),
                        ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
                    ) =>
                {
                    return Ok(());
                }
                command => command?,
            };
            let index = usize::try_from(slot).map_err(Error::other)?;
            let child = self.slots.get_mut(index).ok_or(ErrorKind::InvalidData)?;
            let grants = match command {
                Command::Single(grants) => grants,
                Command::Pair { calls: _, grants: _ } => {
                    return Err(Error::from(ErrorKind::InvalidData));
                }
                Command::Kill => {
                    if let Some(pid) = *child {
                        process::kill_process(pid, Signal::KILL)?;
                    }
                    continue;
                }
            };
            // SAFETY: the fresh binary starts no threads and disables background purging.
            // The declaration is complete before this loop, and only the parent continues.
            let raw = unsafe { libc::fork() };
            if raw < 0_i32 {
                return Err(Error::last_os_error());
            }
            if let Some(pid) = Pid::from_raw(raw) {
                *child = Some(pid);
                drop(grants);
                if !write_node(&mut self.node, &slot.to_le_bytes())? {
                    return Ok(());
                }
            } else {
                self.child(parent, grants, declaration, serve)
            }
        }
    }
}

/// Enter from the fresh executable before argument parsing. Loading must leave the process
/// single-threaded with no open connection. Each worker owns its copy of the declaration.
#[cfg(target_os = "linux")]
pub fn run<T, E: core::fmt::Display>(
    load: fn(UnixStream) -> Result<T, E>,
    serve: fn(T, UnixStream) -> Result<(), E>,
) -> io::Result<()> {
    ignore_stop_signals()?;
    name_process(c"shukuzo-zygote")?;
    close_inherited()?;
    let mut node = UnixStream::from(stdio::stdin().try_clone_to_owned()?);
    stdio::dup2_stdin(File::open("/dev/null")?)?;
    let (count, declaration_socket, grants) = match control::receive(&node) {
        Ok((count, Command::Pair { calls, grants })) => (count, calls, grants),
        Ok((_, Command::Kill | Command::Single(_))) => {
            return Err(Error::from(ErrorKind::InvalidData));
        }
        Err(error)
            if matches!(error.kind(), ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset) =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let (declaration, altstack) = declare(load, declaration_socket, grants)?;
    let (exits, write) = UnixStream::pair()?;
    exits.set_nonblocking(true)?;
    let exits_write = write.as_raw_fd();
    let _ = low_level::pipe::register(libc::SIGCHLD, write)?;
    let slots = vec![None; usize::try_from(count).map_err(Error::other)?];
    if !ready(&mut node)? {
        return Ok(());
    }
    Children { node, exits, exits_write, altstack, slots }.run(declaration, serve)
}

/// Refuses zygote entry off Linux, where process memory enforcement is unavailable.
#[cfg(not(target_os = "linux"))]
pub fn run<T, E: core::fmt::Display>(
    _load: fn(UnixStream) -> Result<T, E>,
    _serve: fn(T, UnixStream) -> Result<(), E>,
) -> io::Result<()> {
    Err(Error::new(ErrorKind::Unsupported, "query workers require Linux"))
}

/// Attempts to return a cleanly finished worker to the warm pool and await a fresh calls socket.
///
/// Returns `None` outside a forked worker or when allocator state cannot reset to the frozen
/// baseline. Once reset succeeds, if the supervisor instructs the worker to retire instead of
/// re-admitting it, this exits immediately via `_exit(0)` without running destructors under the
/// frozen `RLIMIT_DATA`.
#[cfg(target_os = "linux")]
#[must_use]
pub fn try_reuse() -> Option<UnixStream> {
    let grants = shukuzo_allocator::grants_fd()?;
    if !shukuzo_allocator::reset_to_frozen() {
        return None;
    }
    if shukuzo_allocator::send_message(grants, shukuzo_allocator::OP_IDLE, 0, 0).is_none() {
        // SAFETY: supervisor closed grants or retired this worker after statement completion.
        unsafe { libc::_exit(0) }
    }
    let calls = match control::receive_fd(grants) {
        Ok(Some(calls)) => calls,
        Ok(None) => {
            // SAFETY: retire without running destructors under the frozen limit.
            unsafe { libc::_exit(0) }
        }
        Err(_) => {
            // SAFETY: the next call could not be admitted under the frozen limit.
            unsafe { libc::_exit(EXIT_SETUP) }
        }
    };
    if shukuzo_allocator::rearm().is_err() {
        // SAFETY: re-arming RLIMIT_DATA or reading statm failed before serving the next call.
        unsafe { libc::_exit(EXIT_SETUP) }
    }
    Some(calls)
}

/// Query worker reuse is only available on Linux.
#[cfg(not(target_os = "linux"))]
#[must_use]
pub const fn try_reuse() -> Option<UnixStream> {
    None
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::io::{ErrorKind, Read as _, Write as _};
    #[cfg(target_os = "linux")]
    use std::os::unix::net::UnixStream;

    #[cfg(target_os = "linux")]
    use crate::zygote;

    #[cfg(target_os = "linux")]
    #[test]
    fn drain_notifications_empties_more_than_one_chunk() {
        let (mut reader, mut writer) = UnixStream::pair().unwrap();
        reader.set_nonblocking(true).unwrap();
        let burst = vec![1_u8; zygote::NOTIFICATIONS * 3 + 17];
        writer.write_all(&burst).unwrap();
        zygote::drain_notifications(&mut reader).unwrap();
        let mut probe = [0_u8; 1];
        let error = reader.read(&mut probe).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::WouldBlock);
    }
}
