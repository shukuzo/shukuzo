//! The single-threaded parent declares once. Only it signals and reaps its children.

use core::ptr;
use std::fs::File;
use std::io::{self, Error, ErrorKind, Read as _, Write as _};
use std::os::fd::{AsRawFd as _, RawFd};
use std::os::unix::net::UnixStream;

use rustix::event::{self, PollFd, PollFlags};
use rustix::fs::{self, Dir, Mode, OFlags};
use rustix::io::Errno;
use rustix::mm::{self, MapFlags, ProtFlags};
use rustix::process::{self, Pid, Resource, Rlimit, Signal, WaitOptions};
use rustix::{param, stdio};
use signal_hook::{SigId, low_level};

use crate::control::{self, Command};

/// The inherited control socket occupies standard input in the new process.
pub const SOCKET: &str = "SHUKUZO_ZYGOTE_FD";

pub(crate) const QUERY: &str = "SHUKUZO_QUERY_BYTES";
pub(crate) const STACK: &str = "SHUKUZO_QUERY_STACK";
pub(crate) const BUDGET: &str = "SHUKUZO_QUERY_BUDGET";

/// Ready report sent from the zygote to the node: enforced flag, image-known flag, `u64` image.
pub(crate) const READY_BYTES: usize = 10;

/// The worker failed to install its inherited process policy.
const EXIT_SETUP: i32 = 71;

/// Each slot can contribute one pending child notification.
const NOTIFICATIONS: usize = 256;

fn limit(resource: Resource, soft: usize, hard: usize) -> io::Result<()> {
    let current = Some(u64::try_from(soft).map_err(Error::other)?);
    let maximum = Some(u64::try_from(hard).map_err(Error::other)?);
    Ok(process::setrlimit(resource, Rlimit { current, maximum })?)
}

fn inherited(name: &str) -> io::Result<usize> {
    #[expect(clippy::disallowed_methods, reason = "the node passes its limits before startup")]
    let text = std::env::var(name).map_err(|error| Error::other(format!("{name}: {error}")))?;
    text.parse().map_err(|error| Error::other(format!("{name}: {error}")))
}

fn close_inherited() -> io::Result<()> {
    let linux = cfg!(target_os = "linux");
    let path = if linux { "/proc/self/fd" } else { "/dev/fd" };
    let mut descriptors = Dir::new(File::open(path)?)?;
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

fn map_probe(query_bytes: usize) -> io::Result<bool> {
    let size = query_bytes + param::page_size();
    let protection = ProtFlags::READ | ProtFlags::WRITE;
    // SAFETY: the kernel chooses an unused address for a private anonymous mapping.
    match unsafe { mm::mmap_anonymous(ptr::null_mut(), size, protection, MapFlags::PRIVATE) } {
        Err(Errno::NOMEM) => Ok(true),
        Err(error) => Err(Error::from(error)),
        Ok(address) => {
            // SAFETY: this is the whole mapping just obtained and no reference was made.
            unsafe { mm::munmap(address, size) }?;
            Ok(false)
        }
    }
}

#[cfg(target_os = "linux")]
fn probe(query_bytes: usize) -> io::Result<bool> {
    let param = libc::sched_param { sched_priority: 0 };
    // SAFETY: pid 0 targets the calling process; param is a valid sched_param for SCHED_IDLE.
    let status = unsafe { libc::sched_setscheduler(0, libc::SCHED_IDLE, &raw const param) };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    File::options().write(true).open("/proc/self/oom_score_adj")?.write_all(b"1000")?;
    map_probe(query_bytes)
}

#[cfg(not(target_os = "linux"))]
fn probe(query_bytes: usize) -> io::Result<bool> {
    map_probe(query_bytes)
}

fn freeze_image(budget: Option<usize>) -> io::Result<Option<usize>> {
    let Some(hard) = budget else { return Ok(None) };
    let Some(bytes) = shukuzo_allocator::data_bytes() else { return Ok(None) };
    limit(Resource::Data, bytes, hard)?;
    Ok(Some(bytes))
}

fn redirect_output() -> io::Result<()> {
    let null = fs::open(c"/dev/null", OFlags::WRONLY | OFlags::CLOEXEC, Mode::empty())?;
    stdio::dup2_stdout(&null)?;
    stdio::dup2_stderr(&null)?;
    Ok(())
}

#[cfg(target_os = "linux")]
fn isolate_child(parent: Pid) -> io::Result<()> {
    // SAFETY: PR_SET_DUMPABLE takes an integer flag and sets only the calling process.
    let status = unsafe { libc::prctl(libc::PR_SET_DUMPABLE, 0, 0, 0, 0) };
    if status != 0_i32 {
        return Err(Error::last_os_error());
    }
    process::set_parent_process_death_signal(Some(Signal::KILL))?;
    check_parent(parent)?;
    let opened = shukuzo_allocator::open_statm();
    if opened != 0_i32 {
        return Err(Error::from_raw_os_error(opened));
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn isolate_child(parent: Pid) -> io::Result<()> {
    check_parent(parent)
}

fn check_parent(parent: Pid) -> io::Result<()> {
    if process::getppid() != Some(parent) {
        return Err(Error::from(ErrorKind::BrokenPipe));
    }
    Ok(())
}

fn wait_admission(grants: &UnixStream) -> io::Result<bool> {
    let mut byte = [0_u8];
    let read = rustix::io::retry_on_intr(|| rustix::io::read(grants, &mut byte))?;
    if read == 0 {
        return Ok(false);
    }
    let [signal] = byte;
    if signal != 1 {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    Ok(true)
}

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

#[derive(Clone, Copy)]
struct ChildLimits {
    image: Option<usize>,
    query_bytes: usize,
    budget: usize,
}

fn prepare_child(
    parent: Pid,
    exits_write: RawFd,
    grants: &UnixStream,
    limits: &ChildLimits,
) -> io::Result<bool> {
    redirect_output()?;
    isolate_child(parent)?;
    // SAFETY: reset SIGCHLD to default before closing the self-pipe write descriptor.
    let _ = unsafe { libc::signal(libc::SIGCHLD, libc::SIG_DFL) };
    // SAFETY: only the child closes its inherited copy of the SIGCHLD pipe write descriptor.
    unsafe { rustix::io::close(exits_write) };
    if !wait_admission(grants)? {
        return Ok(false);
    }
    if let Some(image) = limits.image {
        let Some(soft) = image.checked_add(limits.query_bytes) else {
            return Err(Error::other("worker data limit overflow"));
        };
        limit(Resource::Data, soft, limits.budget)?;
    }
    Ok(true)
}

struct Children {
    node: UnixStream,
    exits: UnixStream,
    exits_write: RawFd,
    registration: SigId,
    slots: Vec<Option<Pid>>,
    image: Option<usize>,
    query_bytes: usize,
    budget: usize,
}

impl Children {
    fn reap(&mut self) -> io::Result<bool> {
        let _ = self.exits.read(&mut [0; NOTIFICATIONS])?;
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

    fn child<T>(
        self,
        parent: Pid,
        socket: UnixStream,
        grants: UnixStream,
        declaration: T,
        serve: fn(T, UnixStream) -> io::Result<()>,
    ) -> ! {
        let Self {
            node,
            exits,
            exits_write,
            registration: _registration,
            slots: _slots,
            image,
            query_bytes,
            budget,
        } = self;
        // Close parent control descriptors without dropping heap allocations while waiting.
        drop(node);
        drop(exits);
        let status = match prepare_child(
            parent,
            exits_write,
            &grants,
            &ChildLimits { image, query_bytes, budget },
        ) {
            Ok(true) => {
                let floor = image.unwrap_or(0).saturating_add(query_bytes);
                if shukuzo_allocator::arm(grants, floor) != 0_i32 {
                    EXIT_SETUP
                } else {
                    i32::from(serve(declaration, socket).is_err())
                }
            }
            Ok(false) => 0_i32,
            Err(_) => EXIT_SETUP,
        };
        // SAFETY: _exit ends only the child without running inherited destructors.
        unsafe { libc::_exit(status) }
    }

    fn run<T>(
        mut self,
        declaration: T,
        serve: fn(T, UnixStream) -> io::Result<()>,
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
                Err(error) if error.kind() == ErrorKind::UnexpectedEof => return Ok(()),
                command => command?,
            };
            let index = usize::try_from(slot).map_err(Error::other)?;
            let child = self.slots.get_mut(index).ok_or(ErrorKind::InvalidData)?;
            let (socket, grants) = match command {
                Command::Pair { calls, grants } => (calls, grants),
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
                drop((socket, grants));
                if !write_node(&mut self.node, &slot.to_le_bytes())? {
                    return Ok(());
                }
            } else {
                self.child(parent, socket, grants, declaration, serve)
            }
        }
    }
}

/// Enter from the fresh executable before argument parsing. Loading must leave the process
/// single-threaded with no open connection. Each worker owns its copy of the declaration.
pub fn run<T>(
    load: fn(UnixStream) -> io::Result<T>,
    serve: fn(T, UnixStream) -> io::Result<()>,
) -> io::Result<()> {
    let query_bytes = inherited(QUERY)?;
    let stack_bytes = inherited(STACK)?;
    let budget = inherited(BUDGET)?;
    let data = limit(Resource::Data, query_bytes, budget).is_ok();
    let stack = limit(Resource::Stack, stack_bytes, stack_bytes).is_ok();
    close_inherited()?;
    let enforced = probe(query_bytes)? && data && stack;
    let mut node = UnixStream::from(stdio::stdin().try_clone_to_owned()?);
    stdio::dup2_stdin(File::open("/dev/null")?)?;
    let (count, Command::Pair { calls: declaration_socket, grants }) = control::receive(&node)?
    else {
        return Err(Error::from(ErrorKind::InvalidData));
    };
    let installed = shukuzo_allocator::install(grants, query_bytes);
    if installed != 0_i32 {
        return Err(Error::from_raw_os_error(installed));
    }
    let declaration = load(declaration_socket)?;
    let (exits, write) = UnixStream::pair()?;
    let exits_write = write.as_raw_fd();
    let registration = low_level::pipe::register(libc::SIGCHLD, write)?;
    let slots = vec![None; usize::try_from(count).map_err(Error::other)?];
    let disarmed = shukuzo_allocator::disarm();
    if disarmed != 0_i32 {
        return Err(Error::from_raw_os_error(disarmed));
    }
    let image = freeze_image(if enforced { Some(budget) } else { None })?;
    let [b0, b1, b2, b3, b4, b5, b6, b7] =
        u64::try_from(image.unwrap_or(0)).map_err(Error::other)?.to_le_bytes();
    let known = u8::from(image.is_some());
    let ready = [u8::from(enforced), known, b0, b1, b2, b3, b4, b5, b6, b7];
    if !write_node(&mut node, &ready)? {
        return Ok(());
    }
    Children { node, exits, exits_write, registration, slots, image, query_bytes, budget }
        .run(declaration, serve)
}
