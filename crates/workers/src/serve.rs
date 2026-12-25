//! Serving-child spawn/respawn supervisor and isolated child entry point.
//!
//! One serving process `S` holds every client listener and draws dynamic `RLIMIT_DATA` grants from
//! the shared `query_memory` pool with strict priority over SQL statement workers. If `S` exits
//! (including `EXIT_ALLOCATION = 75`), the supervisor releases its reservation and respawns a fresh
//! `S` over the same inherited TCP listeners while the node stays unaffected.

#[cfg(target_os = "linux")]
use core::mem;
#[cfg(target_os = "linux")]
use core::time::Duration;
use std::fs::File;
use std::io;
#[cfg(target_os = "linux")]
use std::io::Write;
#[cfg(not(target_os = "linux"))]
use std::io::Write as _;
#[cfg(target_os = "linux")]
use std::io::{Error, ErrorKind, IoSliceMut, Read as _};
use std::net::TcpListener;
use std::os::fd::OwnedFd;
#[cfg(target_os = "linux")]
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::net::UnixStream;
#[cfg(target_os = "linux")]
use std::path::Path;
#[cfg(target_os = "linux")]
use std::process::ExitStatus;
use std::sync::Arc;

#[cfg(target_os = "linux")]
use rustix::net::{self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags};
#[cfg(target_os = "linux")]
use rustix::process::{self, Pid};
use shukuzo_wasm_form::{FormFile, PeerWeight};
#[cfg(target_os = "linux")]
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, Interest};
#[cfg(target_os = "linux")]
use tokio::process::Child;
#[cfg(target_os = "linux")]
use tokio::sync::watch;

#[cfg(target_os = "linux")]
use crate::control;
#[cfg(target_os = "linux")]
use crate::pool::{self, ServingPool, ServingReservation};
#[cfg(target_os = "linux")]
use crate::shared_page::SharedPageWriter;
#[cfg(target_os = "linux")]
use crate::zygote;

/// Environment variable selecting the serving-child role on standard input before CLI parsing.
pub const SOCKET: &str = "SHUKUZO_SERVE_FD";

/// Maximum descriptors passed in one `SCM_RIGHTS` control message.
#[cfg(target_os = "linux")]
const FD_CHUNK: usize = 8;

/// Ancillary buffer size for one chunk of `FD_CHUNK` descriptors.
#[cfg(target_os = "linux")]
const CMSG_SPACE: usize = rustix::cmsg_space!(ScmRights(FD_CHUNK));

/// Number of little-endian `u32` words in the bootstrap header.
#[cfg(target_os = "linux")]
const HEADER_WORDS: usize = 8;

/// Fixed bootstrap header length in bytes.
#[cfg(target_os = "linux")]
const HEADER_BYTES: usize = HEADER_WORDS * size_of::<u32>();

/// Maximum descriptors accepted in any single inherited group.
#[cfg(target_os = "linux")]
const MAX_GROUP_FDS: usize = 1 << 20;

/// Maximum opaque bootstrap payload size accepted by a serving child.
#[cfg(target_os = "linux")]
const MAX_PAYLOAD_BYTES: usize = 1 << 20;

/// Flag indicating an optional Prometheus listener descriptor follows.
#[cfg(target_os = "linux")]
const FLAG_PROMETHEUS: u32 = 1 << 0;

/// Flag indicating read-only shared page and wakeup descriptors follow.
#[cfg(target_os = "linux")]
const FLAG_SHARED_PAGE: u32 = 1 << 1;

/// Readiness byte sent by the serving child once isolation and allocator hooks are installed.
const READY_BYTE: u8 = 1;

/// Minimum healthy uptime before resetting the respawn backoff to [`pool::MIN_BACKOFF`].
#[cfg(target_os = "linux")]
const STABLE_UPTIME: Duration = Duration::from_secs(5);

/// Listeners, three-lane boundary counts, and static payload retained across respawns.
pub struct Config {
    /// Bound JSON-RPC TCP listeners retained by the node and re-passed on every respawn.
    pub rpc: Vec<TcpListener>,
    /// Bound Flight SQL TCP listeners retained by the node and re-passed on every respawn.
    pub flight: Vec<TcpListener>,
    /// Bound Prometheus TCP listener retained by the node, if enabled.
    pub prometheus: Option<TcpListener>,
    /// Number of fast-lane boundary Unix socket pairs created per serving child generation.
    pub fast_connections: usize,
    /// Number of control-lane boundary Unix socket pairs created per serving child generation.
    pub control_connections: usize,
    /// Number of Flight-lane boundary Unix socket pairs created per generation (`0` when SQL is off).
    pub flight_connections: usize,
    /// Opaque configuration payload passed to each serving child at startup.
    pub payload: Vec<u8>,
}

/// Node-side ends of the three-lane boundary socket pairs created for one serving child generation.
pub struct BoundaryEnds {
    /// Node ends of the fast-lane boundary sockets.
    pub fast: Vec<UnixStream>,
    /// Node ends of the control-lane boundary sockets.
    pub control: Vec<UnixStream>,
    /// Node ends of the Flight-lane boundary sockets (empty when SQL is off).
    pub flight: Vec<UnixStream>,
}

/// Descriptors and opaque configuration received by a newly spawned serving child.
pub struct Inherited {
    /// Inherited JSON-RPC TCP listeners.
    pub rpc: Vec<TcpListener>,
    /// Inherited Flight SQL TCP listeners.
    pub flight: Vec<TcpListener>,
    /// Inherited Prometheus TCP listener, if enabled.
    pub prometheus: Option<TcpListener>,
    /// Serving-child ends of the fast-lane boundary Unix sockets.
    pub fast: Vec<UnixStream>,
    /// Serving-child ends of the control-lane boundary Unix sockets.
    pub control: Vec<UnixStream>,
    /// Serving-child ends of the Flight-lane boundary Unix sockets (empty when SQL is off).
    pub flight_sockets: Vec<UnixStream>,
    /// Read-only shared page `memfd` and wakeup `eventfd` (`None` when omitted).
    pub shared_page: Option<(OwnedFd, OwnedFd)>,
    /// Opaque configuration payload passed by the node.
    pub payload: Vec<u8>,
}

/// Trusted callback wrapping a sealed compiled runtime form file descriptor received from the node.
pub type FormReceiver =
    Arc<dyn Fn(&[u8; crate::shared_page::HASH_BYTES], File) -> FormFile + Send + Sync>;

/// One-shot readiness handle signaled by the serving child once its setup succeeds.
///
/// Dropping `Ready` without calling [`Ready::signal`] closes the bootstrap pipe before the ready
/// byte is sent, so supervision waits for the child's real exit status and returns the startup
/// error instead of respawning in a loop.
pub struct Ready {
    bootstrap: UnixStream,
    form_receiver: FormReceiver,
}

impl Ready {
    /// Returns a `FormFile` receiver trusted for descriptors sent by the node over the boundary.
    ///
    /// Callable only inside a spawned serving child holding [`Ready`]; every file descriptor
    /// delivered by the node for `StateForm` is an owned, read-only, immutable compiled form.
    pub fn form_receiver(&self) -> FormReceiver {
        Arc::clone(&self.form_receiver)
    }

    /// Signals to the supervisor that setup completed and the serving child is ready to serve.
    pub fn signal(mut self) -> io::Result<()> {
        self.bootstrap.write_all(&[READY_BYTE])
    }
}

/// Live generation metadata published when a serving child finishes isolation and starts serving.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Generation {
    /// Monotonic 1-based generation number (incremented on every respawn).
    pub number: u64,
    /// Operating-system process identifier of the live serving child.
    pub pid: u32,
}

#[cfg(target_os = "linux")]
struct GroupCounts {
    rpc: usize,
    flight_listeners: usize,
    fast: usize,
    control: usize,
    flight_lane: usize,
    payload: usize,
}

#[cfg(target_os = "linux")]
impl GroupCounts {
    const fn valid(&self) -> bool {
        let listeners_ok = self.rpc <= MAX_GROUP_FDS && self.flight_listeners <= MAX_GROUP_FDS;
        let lanes_ok = self.fast <= MAX_GROUP_FDS
            && self.control <= MAX_GROUP_FDS
            && self.flight_lane <= MAX_GROUP_FDS;
        listeners_ok && lanes_ok && self.payload <= MAX_PAYLOAD_BYTES
    }
}

#[cfg(target_os = "linux")]
fn send_fd_chunk(pipe: &tokio::net::UnixStream, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    let marker = [u8::try_from(rights.len()).map_err(Error::other)?];
    control::send_bytes::<CMSG_SPACE, _>(pipe, &marker, rights)
}

#[cfg(target_os = "linux")]
async fn send_fds(pipe: &tokio::net::UnixStream, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    let (chunks, remainder) = rights.as_chunks::<FD_CHUNK>();
    for chunk in chunks {
        pipe.async_io(Interest::WRITABLE, || send_fd_chunk(pipe, chunk)).await?;
    }
    if !remainder.is_empty() {
        pipe.async_io(Interest::WRITABLE, || send_fd_chunk(pipe, remainder)).await?;
    }
    Ok(())
}

#[cfg(target_os = "linux")]
fn receive_fds(pipe: &UnixStream, expected: usize) -> io::Result<Vec<OwnedFd>> {
    let mut descriptors = Vec::with_capacity(expected);
    // Bound: each recvmsg yields one non-empty chunk until all `expected` descriptors arrive.
    while descriptors.len() < expected {
        #[expect(
            clippy::disallowed_types,
            reason = "rustix takes ancillary storage as MaybeUninit bytes"
        )]
        let mut space = [mem::MaybeUninit::uninit(); CMSG_SPACE];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let mut marker = [0_u8; 1];
        let message = rustix::io::retry_on_intr(|| {
            net::recvmsg(
                pipe,
                &mut [IoSliceMut::new(&mut marker)],
                &mut control,
                RecvFlags::CMSG_CLOEXEC,
            )
        })?;
        let before = descriptors.len();
        for ancillary in control.drain() {
            let RecvAncillaryMessage::ScmRights(rights) = ancillary else { continue };
            descriptors.extend(rights);
        }
        if message.flags.contains(ReturnFlags::CTRUNC) {
            return Err(Error::other("truncated serving child descriptors"));
        }
        if message.bytes == 0 {
            return Err(Error::from(ErrorKind::UnexpectedEof));
        }
        let want = usize::from(marker[0]);
        let received = descriptors.len() - before;
        let valid_chunk = want > 0 && want <= FD_CHUNK && received == want;
        if !valid_chunk || descriptors.len() > expected {
            return Err(Error::from(ErrorKind::InvalidData));
        }
    }
    Ok(descriptors)
}

#[cfg(target_os = "linux")]
fn encode_header(
    parent_pid: i32,
    flags: u32,
    counts: &GroupCounts,
) -> io::Result<[u8; HEADER_BYTES]> {
    let fields = [
        u32::try_from(parent_pid).map_err(Error::other)?,
        u32::try_from(counts.rpc).map_err(Error::other)?,
        u32::try_from(counts.flight_listeners).map_err(Error::other)?,
        flags,
        u32::try_from(counts.fast).map_err(Error::other)?,
        u32::try_from(counts.control).map_err(Error::other)?,
        u32::try_from(counts.flight_lane).map_err(Error::other)?,
        u32::try_from(counts.payload).map_err(Error::other)?,
    ];
    let mut header = [0_u8; HEADER_BYTES];
    let (chunks, _) = header.as_chunks_mut::<{ size_of::<u32>() }>();
    // reason: `HEADER_BYTES` equals `HEADER_WORDS * size_of::<u32>()`, so both sides have `HEADER_WORDS` elements.
    for (slot, value) in chunks.iter_mut().zip(fields) {
        *slot = value.to_le_bytes();
    }
    Ok(header)
}

#[cfg(target_os = "linux")]
struct BootstrapHeader {
    parent: Pid,
    has_prometheus: bool,
    has_shared_page: bool,
    counts: GroupCounts,
}

#[cfg(target_os = "linux")]
fn decode_header(header: &[u8; HEADER_BYTES]) -> io::Result<BootstrapHeader> {
    let mut words = [0_u32; HEADER_WORDS];
    let (chunks, _) = header.as_chunks::<{ size_of::<u32>() }>();
    // reason: `HEADER_BYTES` equals `HEADER_WORDS * size_of::<u32>()`, so both sides have `HEADER_WORDS` elements.
    for (slot, chunk) in words.iter_mut().zip(chunks) {
        *slot = u32::from_le_bytes(*chunk);
    }
    let parent_raw = i32::try_from(words[0]).map_err(Error::other)?;
    let parent = Pid::from_raw(parent_raw).ok_or(ErrorKind::InvalidData)?;
    let flags = words[3];
    let counts = GroupCounts {
        rpc: usize::try_from(words[1]).map_err(Error::other)?,
        flight_listeners: usize::try_from(words[2]).map_err(Error::other)?,
        fast: usize::try_from(words[4]).map_err(Error::other)?,
        control: usize::try_from(words[5]).map_err(Error::other)?,
        flight_lane: usize::try_from(words[6]).map_err(Error::other)?,
        payload: usize::try_from(words[7]).map_err(Error::other)?,
    };
    if !counts.valid() {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    Ok(BootstrapHeader {
        parent,
        has_prometheus: flags & FLAG_PROMETHEUS != 0,
        has_shared_page: flags & FLAG_SHARED_PAGE != 0,
        counts,
    })
}

#[cfg(target_os = "linux")]
fn take_as<T: From<OwnedFd>>(
    iter: &mut std::vec::IntoIter<OwnedFd>,
    count: usize,
) -> io::Result<Vec<T>> {
    let mut taken = Vec::with_capacity(count);
    for _ in 0..count {
        taken.push(T::from(iter.next().ok_or(ErrorKind::InvalidData)?));
    }
    Ok(taken)
}

/// Enter the serving child process before argument parsing or spawning any threads.
///
/// Closes any leaked descriptors, receives inherited listeners, three-lane boundary sockets,
/// shared page descriptors, and the grant channel over stdin, applies Linux isolation and
/// allocator hooks, and invokes `serve` with a [`Ready`] handle to signal once setup succeeds.
#[cfg(target_os = "linux")]
pub fn run<T, F: FnOnce(Inherited, Ready) -> T>(serve: F) -> io::Result<T> {
    let mut bootstrap = zygote::enter_child(c"shukuzo-serve")?;

    let mut header_bytes = [0_u8; HEADER_BYTES];
    bootstrap.read_exact(&mut header_bytes)?;
    let header = decode_header(&header_bytes)?;
    let mut payload = vec![0_u8; header.counts.payload];
    bootstrap.read_exact(&mut payload)?;

    let total_fds = 1
        + if header.has_shared_page { 2 } else { 0 }
        + header.counts.fast
        + header.counts.control
        + header.counts.flight_lane
        + header.counts.rpc
        + header.counts.flight_listeners
        + usize::from(header.has_prometheus);
    let mut descriptors = receive_fds(&bootstrap, total_fds)?.into_iter();
    let grants = UnixStream::from(descriptors.next().ok_or(ErrorKind::InvalidData)?);
    let shared_page = if header.has_shared_page {
        let page = descriptors.next().ok_or(ErrorKind::InvalidData)?;
        let wakeup = descriptors.next().ok_or(ErrorKind::InvalidData)?;
        Some((page, wakeup))
    } else {
        None
    };
    let fast = take_as(&mut descriptors, header.counts.fast)?;
    let control = take_as(&mut descriptors, header.counts.control)?;
    let flight_sockets = take_as(&mut descriptors, header.counts.flight_lane)?;
    let rpc = take_as(&mut descriptors, header.counts.rpc)?;
    let flight = take_as(&mut descriptors, header.counts.flight_listeners)?;
    let prometheus = if header.has_prometheus {
        Some(TcpListener::from(descriptors.next().ok_or(ErrorKind::InvalidData)?))
    } else {
        None
    };

    // Clients wait for this process, so it yields to the node and still outweighs the SQL workers.
    PeerWeight::below_caller().take()?;
    let _ = zygote::install_isolation(grants)?;
    zygote::harden_child(header.parent)?;
    let form_receiver: FormReceiver = Arc::new(|_code_hash, file| {
        // SAFETY: `Ready` is only constructed inside `serve::run` for a serving child whose
        // boundary sockets connect exclusively to the trusted node process, and the node sends
        // only sealed compiled runtime form descriptors for `StateForm`.
        unsafe { FormFile::received(file) }
    });
    let ready = Ready { bootstrap, form_receiver };

    Ok(serve(
        Inherited { rpc, flight, prometheus, fast, control, flight_sockets, shared_page, payload },
        ready,
    ))
}

#[cfg(target_os = "linux")]
fn socket_pairs(count: usize) -> io::Result<(Vec<UnixStream>, Vec<UnixStream>)> {
    let mut node = Vec::with_capacity(count);
    let mut child = Vec::with_capacity(count);
    for _ in 0..count {
        let (left, right) = UnixStream::pair()?;
        node.push(left);
        child.push(right);
    }
    Ok((node, child))
}

#[cfg(target_os = "linux")]
fn open_shared_page(
    writer: Option<&Arc<SharedPageWriter>>,
) -> io::Result<Option<(OwnedFd, OwnedFd)>> {
    writer.map(|page| page.open_readonly().map_err(Error::from)).transpose()
}

#[cfg(target_os = "linux")]
struct PendingReady {
    bootstrap: tokio::net::UnixStream,
    boundary: BoundaryEnds,
    /// The child's ends, kept until it has received them.
    passed: BootstrapBundle,
}

#[cfg(target_os = "linux")]
enum Readiness {
    Waiting(Box<PendingReady>),
    ClosedBeforeReady,
    Ready,
}

#[cfg(target_os = "linux")]
enum DriveOutcome {
    Stopped,
    Exited(ExitStatus),
}

#[cfg(target_os = "linux")]
enum GrantStep {
    Continue(bool),
    Done(DriveOutcome),
}

#[cfg(target_os = "linux")]
async fn stop_child(child: &mut Child) {
    // reason: child may have already exited before kill arrives.
    drop(child.kill().await);
    // reason: reap best-effort on shutdown after kill.
    drop(child.wait().await);
}

#[cfg(target_os = "linux")]
async fn read_ready(startup: &mut Readiness) -> io::Result<Option<u8>> {
    let Readiness::Waiting(waiting) = startup else { return core::future::pending().await };
    let mut ack = [0_u8; 1];
    let read = waiting.bootstrap.read(&mut ack).await?;
    if read == 0 { Ok(None) } else { Ok(Some(ack[0])) }
}

#[cfg(target_os = "linux")]
fn monotonic_now() -> std::time::Instant {
    #[expect(
        clippy::disallowed_methods,
        reason = "serving supervision measures generation uptime for backoff resets and logs"
    )]
    std::time::Instant::now()
}

#[cfg(target_os = "linux")]
fn elapsed_since(started: std::time::Instant) -> Duration {
    #[expect(
        clippy::disallowed_methods,
        reason = "serving supervision measures generation uptime for backoff resets and logs"
    )]
    started.elapsed()
}

#[cfg(target_os = "linux")]
async fn handle_grant_message(
    child: &mut Child,
    grants: &tokio::net::UnixStream,
    hold: &ServingReservation,
    last_refused: &mut Option<usize>,
    stop: &mut watch::Receiver<bool>,
    message: &[u8; shukuzo_allocator::MESSAGE_BYTES],
) -> io::Result<GrantStep> {
    let shukuzo_allocator::GrantMessage { op, first, second } =
        shukuzo_allocator::decode_message(message);
    let answer = match op {
        shukuzo_allocator::OP_UP => {
            let granted = tokio::select! {
                biased;
                () = pool::wait_stop_signal(stop) => {
                    stop_child(child).await;
                    return Ok(GrantStep::Done(DriveOutcome::Stopped));
                }
                granted = hold.up(first, second) => granted,
                status = child.wait() => return Ok(GrantStep::Done(DriveOutcome::Exited(status?))),
            };
            if granted == 0 {
                *last_refused = Some(first);
            }
            Some(granted)
        }
        shukuzo_allocator::OP_TRY_UP => Some(hold.try_up(first, second)),
        shukuzo_allocator::OP_DOWN => hold.down(first).ok(),
        _ => None,
    };
    let Some(reply) = answer else {
        // reason: protocol violation on the grant channel terminates the serving child.
        drop(child.kill().await);
        return Ok(GrantStep::Continue(false));
    };
    Ok(GrantStep::Continue(pool::write_reply(grants, reply).await.is_ok()))
}

#[cfg(target_os = "linux")]
fn finish_exit(status: ExitStatus, startup: &Readiness) -> io::Result<DriveOutcome> {
    match startup {
        Readiness::Ready => Ok(DriveOutcome::Exited(status)),
        Readiness::Waiting(pending) => {
            let mut byte = [0_u8; 1];
            if matches!(pending.bootstrap.try_read(&mut byte), Ok(1)) && byte[0] == READY_BYTE {
                return Ok(DriveOutcome::Exited(status));
            }
            Err(Error::other(format!("serving child failed at startup ({status})")))
        }
        Readiness::ClosedBeforeReady => {
            Err(Error::other(format!("serving child failed at startup ({status})")))
        }
    }
}

#[cfg(target_os = "linux")]
async fn handle_ready_event<F: FnMut(BoundaryEnds) -> io::Result<Fut>, Fut: Future<Output = ()>>(
    spawned: &mut Spawned,
    generation: u64,
    generations: &watch::Sender<Option<Generation>>,
    attach: &mut F,
    event: io::Result<Option<u8>>,
) -> io::Result<Option<Fut>> {
    match event {
        Ok(Some(READY_BYTE)) => {
            let Readiness::Waiting(pending) = mem::replace(&mut spawned.startup, Readiness::Ready)
            else {
                return Ok(None);
            };
            let PendingReady { bootstrap, boundary, passed } = *pending;
            drop((bootstrap, passed));
            let join = match attach(boundary) {
                Ok(join) => join,
                Err(error) => {
                    stop_child(&mut spawned.child).await;
                    return Err(error);
                }
            };
            let _ =
                generations.send_replace(Some(Generation { number: generation, pid: spawned.pid }));
            Ok(Some(join))
        }
        Ok(None) => {
            spawned.startup = Readiness::ClosedBeforeReady;
            Ok(None)
        }
        Err(error) if error.kind() == ErrorKind::ConnectionReset => {
            spawned.startup = Readiness::ClosedBeforeReady;
            Ok(None)
        }
        Ok(Some(_)) | Err(_) => {
            stop_child(&mut spawned.child).await;
            Err(Error::other("serving child sent invalid readiness signal"))
        }
    }
}

#[cfg(target_os = "linux")]
impl Spawned {
    async fn drive<F: FnMut(BoundaryEnds) -> io::Result<Fut>, Fut: Future<Output = ()>>(
        &mut self,
        hold: &ServingReservation,
        last_refused: &mut Option<usize>,
        stop: &mut watch::Receiver<bool>,
        generation: u64,
        generations: &watch::Sender<Option<Generation>>,
        attach: &mut F,
    ) -> (io::Result<DriveOutcome>, Option<Fut>) {
        let mut grant_buf = [0_u8; shukuzo_allocator::MESSAGE_BYTES];
        let mut grant_len = 0;
        let mut grants_open = true;
        let mut active_join = None;
        // Bound: handles one readiness, grant exchange, exit, or stop notification per iteration.
        loop {
            let Some(rest) = grant_buf.get_mut(grant_len..) else {
                return (Err(Error::from(ErrorKind::InvalidData)), active_join);
            };
            let waiting_ready = matches!(self.startup, Readiness::Waiting(_));
            tokio::select! {
                biased;
                () = pool::wait_stop_signal(stop) => {
                    stop_child(&mut self.child).await;
                    return (Ok(DriveOutcome::Stopped), active_join);
                }
                status = self.child.wait() => return match status {
                    Ok(status) => (finish_exit(status, &self.startup), active_join),
                    Err(error) => {
                        stop_child(&mut self.child).await;
                        (Err(error), active_join)
                    }
                },
                ready = read_ready(&mut self.startup), if waiting_ready => {
                    match handle_ready_event(self, generation, generations, attach, ready).await {
                        Ok(Some(join)) => active_join = Some(join),
                        Ok(None) => {}
                        Err(error) => return (Err(error), active_join),
                    }
                }
                read = self.grants.read(rest), if grants_open => match read {
                    Err(_) | Ok(0) => grants_open = false,
                    Ok(count) => {
                        grant_len += count;
                        if grant_len < shukuzo_allocator::MESSAGE_BYTES {
                            continue;
                        }
                        grant_len = 0;
                        match handle_grant_message(
                            &mut self.child,
                            &self.grants,
                            hold,
                            last_refused,
                            stop,
                            &grant_buf,
                        )
                        .await
                        {
                            Ok(GrantStep::Continue(open)) => grants_open = open,
                            Ok(GrantStep::Done(DriveOutcome::Exited(status))) => {
                                return (finish_exit(status, &self.startup), active_join);
                            }
                            Ok(GrantStep::Done(DriveOutcome::Stopped)) => {
                                return (Ok(DriveOutcome::Stopped), active_join);
                            }
                            Err(error) => {
                                stop_child(&mut self.child).await;
                                return (Err(error), active_join);
                            }
                        }
                    }
                },
            }
        }
    }
}

#[cfg(target_os = "linux")]
struct Spawned {
    child: Child,
    grants: tokio::net::UnixStream,
    startup: Readiness,
    pid: u32,
}

#[cfg(target_os = "linux")]
struct BootstrapBundle {
    grants: UnixStream,
    shared_page: Option<(OwnedFd, OwnedFd)>,
    fast: Vec<UnixStream>,
    control: Vec<UnixStream>,
    flight_sockets: Vec<UnixStream>,
}

#[cfg(target_os = "linux")]
fn collect_rights<'fd>(config: &'fd Config, bundle: &'fd BootstrapBundle) -> Vec<BorrowedFd<'fd>> {
    let mut rights = Vec::with_capacity(
        1 + if bundle.shared_page.is_some() { 2 } else { 0 }
            + bundle.fast.len()
            + bundle.control.len()
            + bundle.flight_sockets.len()
            + config.rpc.len()
            + config.flight.len()
            + usize::from(config.prometheus.is_some()),
    );
    rights.push(bundle.grants.as_fd());
    if let Some((page, wakeup)) = &bundle.shared_page {
        rights.push(page.as_fd());
        rights.push(wakeup.as_fd());
    }
    rights.extend(bundle.fast.iter().map(UnixStream::as_fd));
    rights.extend(bundle.control.iter().map(UnixStream::as_fd));
    rights.extend(bundle.flight_sockets.iter().map(UnixStream::as_fd));
    rights.extend(config.rpc.iter().map(TcpListener::as_fd));
    rights.extend(config.flight.iter().map(TcpListener::as_fd));
    if let Some(listener) = &config.prometheus {
        rights.push(listener.as_fd());
    }
    rights
}

#[cfg(target_os = "linux")]
async fn send_bootstrap(
    bootstrap: &mut tokio::net::UnixStream,
    config: &Config,
    parent_pid: i32,
    bundle: &BootstrapBundle,
) -> io::Result<()> {
    let mut flags: u32 = 0;
    if config.prometheus.is_some() {
        flags |= FLAG_PROMETHEUS;
    }
    if bundle.shared_page.is_some() {
        flags |= FLAG_SHARED_PAGE;
    }
    let counts = GroupCounts {
        rpc: config.rpc.len(),
        flight_listeners: config.flight.len(),
        fast: bundle.fast.len(),
        control: bundle.control.len(),
        flight_lane: bundle.flight_sockets.len(),
        payload: config.payload.len(),
    };
    let header = encode_header(parent_pid, flags, &counts)?;
    bootstrap.write_all(&header).await?;
    if !config.payload.is_empty() {
        bootstrap.write_all(&config.payload).await?;
    }
    send_fds(bootstrap, &collect_rights(config, bundle)).await
}

#[cfg(target_os = "linux")]
async fn spawn_generation(
    pool: &ServingPool,
    shared_page: Option<&Arc<SharedPageWriter>>,
    config: &Config,
    parent_pid: i32,
) -> io::Result<Spawned> {
    let (fast_node, fast_child) = socket_pairs(config.fast_connections)?;
    let (control_node, control_child) = socket_pairs(config.control_connections)?;
    let (flight_node, flight_child) = socket_pairs(config.flight_connections)?;
    let page_fds = open_shared_page(shared_page)?;
    let (bootstrap_node, bootstrap_child) = UnixStream::pair()?;
    bootstrap_node.set_nonblocking(true)?;
    let mut bootstrap = tokio::net::UnixStream::from_std(bootstrap_node)?;
    let (grants_node, grants_child) = UnixStream::pair()?;
    grants_node.set_nonblocking(true)?;
    let grants = tokio::net::UnixStream::from_std(grants_node)?;

    let mut child = pool::spawn_child(
        Path::new("/proc/self/exe"),
        pool.query_bytes(),
        pool.stack_bytes(),
        pool.budget_bytes(),
        SOCKET,
        bootstrap_child,
    )?;
    let Some(pid) = child.id() else {
        stop_child(&mut child).await;
        return Err(Error::from(ErrorKind::UnexpectedEof));
    };

    let bundle = BootstrapBundle {
        grants: grants_child,
        shared_page: page_fds,
        fast: fast_child,
        control: control_child,
        flight_sockets: flight_child,
    };
    if let Err(error) = send_bootstrap(&mut bootstrap, config, parent_pid, &bundle).await {
        // reason: terminate a child that failed before receiving bootstrap descriptors.
        drop(child.kill().await);
        let status = child.wait().await?;
        return Err(Error::other(format!("serving child failed at startup ({status}): {error}")));
    }
    let startup = Readiness::Waiting(Box::new(PendingReady {
        bootstrap,
        boundary: BoundaryEnds { fast: fast_node, control: control_node, flight: flight_node },
        passed: bundle,
    }));
    Ok(Spawned { child, grants, startup, pid })
}

#[cfg(target_os = "linux")]
struct GenerationEnd {
    pid: u32,
    grant: usize,
    refused: Option<usize>,
    uptime: Duration,
    ready: bool,
    outcome: io::Result<DriveOutcome>,
}

#[cfg(target_os = "linux")]
async fn run_generation<F: FnMut(BoundaryEnds) -> io::Result<Fut>, Fut: Future<Output = ()>>(
    pool: &ServingPool,
    shared_page: Option<&Arc<SharedPageWriter>>,
    config: &Config,
    stop: &mut watch::Receiver<bool>,
    generation: u64,
    generations: &watch::Sender<Option<Generation>>,
    attach: &mut F,
) -> Option<GenerationEnd> {
    let hold = tokio::select! {
        biased;
        () = pool::wait_stop_signal(stop) => return None,
        reserved = pool.reserve_initial() => match reserved {
            Ok(hold) => hold,
            Err(error) => {
                return Some(GenerationEnd {
                    pid: 0,
                    grant: 0,
                    refused: None,
                    uptime: Duration::ZERO,
                    ready: false,
                    outcome: Err(error),
                });
            }
        },
    };
    let started = monotonic_now();
    let parent_pid = process::getpid().as_raw_pid();
    let mut spawned = match spawn_generation(pool, shared_page, config, parent_pid).await {
        Ok(spawned) => spawned,
        Err(error) => {
            let grant = hold.granted_bytes();
            drop(hold);
            return Some(GenerationEnd {
                pid: 0,
                grant,
                refused: None,
                uptime: elapsed_since(started),
                ready: false,
                outcome: Err(error),
            });
        }
    };
    let pid = spawned.pid;
    let mut last_refused = None;
    let (outcome, active_join) =
        spawned.drive(&hold, &mut last_refused, stop, generation, generations, attach).await;
    let grant = hold.granted_bytes();
    let uptime = elapsed_since(started);
    drop(spawned);
    drop(hold);
    let ready = active_join.is_some();
    if let Some(join) = active_join {
        join.await;
    }
    Some(GenerationEnd { pid, grant, refused: last_refused, uptime, ready, outcome })
}

#[cfg(target_os = "linux")]
/// Spawn and supervise the serving child `S`, respawning it on the same inherited listeners
/// whenever it exits until `stop` becomes `true`.
///
/// Each generation receives fresh three-lane boundary socket sets (with node ends handed to
/// `attach`, whose returned future joins the previous generation's lanes before the next
/// generation attaches), fresh read-only shared page descriptors, and a priority memory
/// reservation drawn from `pool`. Only a startup failure before any generation has attached stops
/// supervision; later generations log grant, refusal, and uptime details and retry with capped
/// backoff.
pub async fn supervise<
    F: FnMut(BoundaryEnds) -> io::Result<Fut>,
    Fut: Future<Output = ()>,
    W: Write + Send,
>(
    pool: ServingPool,
    shared_page: Option<Arc<SharedPageWriter>>,
    config: Config,
    mut stop: watch::Receiver<bool>,
    generations: watch::Sender<Option<Generation>>,
    mut attach: F,
    output: &mut W,
) -> io::Result<()> {
    let counts = GroupCounts {
        rpc: config.rpc.len(),
        flight_listeners: config.flight.len(),
        fast: config.fast_connections,
        control: config.control_connections,
        flight_lane: config.flight_connections,
        payload: config.payload.len(),
    };
    if !counts.valid() {
        return Err(Error::from(ErrorKind::InvalidInput));
    }
    let mut generation: u64 = 0;
    let mut ever_ready = false;
    let mut backoff = pool::MIN_BACKOFF;
    // Bound: runs one serving-child generation per pass until `stop` becomes `true`.
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        generation += 1;
        let Some(run) = run_generation(
            &pool,
            shared_page.as_ref(),
            &config,
            &mut stop,
            generation,
            &generations,
            &mut attach,
        )
        .await
        else {
            return Ok(());
        };
        ever_ready |= run.ready;
        let reason = match run.outcome {
            Ok(DriveOutcome::Stopped) => return Ok(()),
            Ok(DriveOutcome::Exited(status)) => {
                if run.uptime >= STABLE_UPTIME {
                    backoff = pool::MIN_BACKOFF;
                }
                format!("exited ({status})")
            }
            Err(error) if !ever_ready => return Err(error),
            Err(error) => format!("failed at startup ({error})"),
        };
        if *stop.borrow() {
            return Ok(());
        }
        let refused = match run.refused {
            Some(bytes) => format!("{bytes} B"),
            None => String::from("none"),
        };
        // reason: a closed log stream must not abort serving-child supervision.
        writeln!(
            output,
            "serving child (generation {generation}, pid {}, grant {} B, refused {refused}, uptime {} ms) {reason}, respawning in {} ms",
            run.pid,
            run.grant,
            run.uptime.as_millis(),
            backoff.as_millis(),
        )
        .unwrap_or(());
        tokio::select! {
            biased;
            () = pool::wait_stop_signal(&mut stop) => return Ok(()),
            () = tokio::time::sleep(backoff) => {}
        }
        backoff = pool::next_backoff(backoff);
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::os::fd::AsFd as _;
    #[cfg(target_os = "linux")]
    use std::os::unix::process::ExitStatusExt as _;

    #[cfg(target_os = "linux")]
    use tokio::io::AsyncWriteExt as _;

    #[cfg(target_os = "linux")]
    #[test]
    fn bootstrap_accepts_all_flight_lanes_on_a_large_host() {
        let counts = crate::serve::GroupCounts {
            rpc: 2,
            flight_listeners: 2,
            fast: 64,
            control: 64,
            flight_lane: 64 * crate::pool::PER_CORE,
            payload: 0,
        };
        assert!(counts.valid());
        let header = crate::serve::encode_header(1, 0, &counts).unwrap();
        assert_eq!(
            crate::serve::decode_header(&header).unwrap().counts.flight_lane,
            counts.flight_lane
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn send_fd_chunk_returns_broken_pipe_on_closed_peer() {
        let (sender, receiver) = tokio::net::UnixStream::pair().unwrap();
        drop(receiver);
        let error = crate::serve::send_fd_chunk(&sender, &[sender.as_fd()]).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn finish_exit_recognizes_buffered_ready_byte() {
        let status = std::process::ExitStatus::from_raw(0);
        let (node, mut child) = tokio::net::UnixStream::pair().unwrap();
        child.write_all(&[crate::serve::READY_BYTE]).await.unwrap();
        node.readable().await.unwrap();
        let waiting = crate::serve::Readiness::Waiting(Box::new(crate::serve::PendingReady {
            bootstrap: node,
            boundary: crate::serve::BoundaryEnds {
                fast: Vec::new(),
                control: Vec::new(),
                flight: Vec::new(),
            },
            passed: crate::serve::BootstrapBundle {
                grants: std::os::unix::net::UnixStream::pair().unwrap().0,
                shared_page: None,
                fast: Vec::new(),
                control: Vec::new(),
                flight_sockets: Vec::new(),
            },
        }));
        assert!(matches!(
            crate::serve::finish_exit(status, &waiting),
            Ok(crate::serve::DriveOutcome::Exited(exit)) if exit == status
        ));
    }
}
