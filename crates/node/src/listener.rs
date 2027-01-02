//! TCP listeners of the node's servers.

use core::convert::Infallible;
use core::net::SocketAddr;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::io;
use std::os::fd::OwnedFd;
use std::sync::Arc;

use rustix::io::Errno;
use rustix::net::{AddressFamily, SocketType, sockopt};
use sc_network::Multiaddr;
use sc_network::multiaddr::Protocol;
use shukuzo_core::memory::{Budget, Charge};
use tokio::net::{TcpListener, TcpStream};

/// Finite listen backlog passed to `listen(2)`, bounding unaccepted socket memory.
const ACCEPT_BACKLOG: i32 = 1024;

/// Default per-socket receive and send buffer size (64 KiB requested; 128 KiB effective on Linux).
pub const SOCKET_BUFFER_BYTES: usize = 64 << 10;

/// Receive buffer size used while receiving a large JSON-RPC body (`> 64 KiB`).
///
/// Requests 3 MiB so large WAN uploads run at full speed (subject to the host's `rmem_max` clamp
/// on Linux) before `pin_recv_buffer` restores `SOCKET_BUFFER_BYTES`.
pub const UNLOCKED_RECV_BUFFER_BYTES: usize = 3 << 20;

/// The wait before accepting again after a failure of the listener itself, such as descriptor
/// exhaustion, as axum's server waits.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// What the memory plan holds of every connection's answers, the kernel's double of
/// `SOCKET_BUFFER_BYTES`.
const PLANNED_SEND_BYTES: usize = 2 * SOCKET_BUFFER_BYTES;

/// Poll interval while a peer has more than `PLANNED_SEND_BYTES` to acknowledge.
const SENT_POLL: Duration = Duration::from_secs(1);

/// Maximum trailing bytes discarded while waiting for peer EOF during a clean close.
const CLEAN_CLOSE_DRAIN_CAP: usize = SOCKET_BUFFER_BYTES;

/// Stack scratch buffer size used while draining peer bytes during a clean close.
const CLEAN_CLOSE_SCRATCH_BYTES: usize = 256;

/// Poll interval while waiting for a half-closed peer to ACK our queued reply and `FIN`.
const CLEAN_CLOSE_DRAIN_POLL: Duration = Duration::from_millis(5);

/// Send-side kernel memory policy applied to an accepted client TCP socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendCap {
    /// Caps unsent send-queue bytes via `TCP_NOTSENT_LOWAT` while keeping `SO_SNDBUF` autotuned.
    Lowat(usize),
    /// Pins `SO_SNDBUF` directly (used where bulk WAN download throughput is not needed).
    Buffer(usize),
}

/// A P2P socket held without listening until litep2p takes over.
#[derive(Debug)]
pub(crate) struct Socket(OwnedFd);

/// Whether a listener may be left out when the host has no interface for its address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The listener is left out as `None` where the address is unavailable.
    Optional,
    /// Every refusal is an error.
    Required,
}

/// Binds and listens at `address` with a finite backlog (`ACCEPT_BACKLOG`), ready for
/// `TcpListener::from_std`.
///
/// An IPv6 socket is bound to IPv6 alone: a dual-stack `[::]` holds its port on IPv4 too, so
/// beside `0.0.0.0` at the same port its bind fails on Linux. An `Optional` address the host has no
/// interface for is `None`, as sc-rpc-server leaves an optional endpoint out; every other refusal,
/// an address in use among them, names the listener, its address and its flag.
///
/// # Errors
///
/// Returns an error naming the listener, its address and its flag when a required bind fails or an
/// optional bind fails for a reason other than an absent interface.
pub fn bind(
    name: &str,
    flag: &str,
    address: &SocketAddr,
    presence: Presence,
) -> io::Result<Option<std::net::TcpListener>> {
    bound(name, flag, address, presence, server(address))
}

fn server(address: &SocketAddr) -> io::Result<std::net::TcpListener> {
    let Socket(socket) = reserve(address)?;
    rustix::net::listen(&socket, ACCEPT_BACKLOG)?;
    let listener = std::net::TcpListener::from(socket);
    listener.set_nonblocking(true)?;
    Ok(listener)
}

pub(crate) fn p2p(
    flag: &str,
    address: &SocketAddr,
    presence: Presence,
) -> io::Result<Option<Socket>> {
    bound("P2P", flag, address, presence, reserve(address))
}

fn bound<T>(
    name: &str,
    flag: &str,
    address: &SocketAddr,
    presence: Presence,
    result: io::Result<T>,
) -> io::Result<Option<T>> {
    match result {
        Ok(socket) => Ok(Some(socket)),
        Err(error)
            if presence == Presence::Optional
                && (error.kind() == io::ErrorKind::AddrNotAvailable
                    || error.raw_os_error() == Some(Errno::AFNOSUPPORT.raw_os_error())) =>
        {
            Ok(None)
        }
        // plainstyle-allow(io-error-constructor): returning the raw OS error would drop the listener name, address and flag
        Err(error) => Err(io::Error::new(
            error.kind(),
            format!(
                "bind the {name} listener at {address}: {error}; free it or set another with {flag}"
            ),
        )),
    }
}

/// Leaves a service off only when another process owns its unrequested default.
pub fn available<T>(result: io::Result<T>, requested: Option<u16>) -> io::Result<Option<T>> {
    match result {
        Ok(bound) => Ok(Some(bound)),
        Err(error) if requested.is_none() && error.kind() == io::ErrorKind::AddrInUse => {
            crate::cli::logging::event::Serving::Disabled { error: &error }.emit();
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn reserve(address: &SocketAddr) -> io::Result<Socket> {
    let domain = match address {
        SocketAddr::V4(_) => AddressFamily::INET,
        SocketAddr::V6(_) => AddressFamily::INET6,
    };
    let socket = rustix::net::socket(domain, SocketType::STREAM, None)?;
    rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::CLOEXEC)?;
    if address.is_ipv6() {
        sockopt::set_ipv6_v6only(&socket, true)?;
    }
    sockopt::set_socket_reuseaddr(&socket, true)?;
    rustix::net::bind(&socket, address)?;
    Ok(Socket(socket))
}

/// The socket a TCP or WebSocket listen address names, as litep2p reads a listen address
/// (`sc-network` `litep2p/mod.rs:281-324`); none for any other.
pub(crate) fn socket(address: &Multiaddr) -> Option<SocketAddr> {
    let mut protocols = address.iter();
    let first = protocols.next()?;
    let ip = if let Protocol::Ip4(ip) = first {
        core::net::IpAddr::V4(ip)
    } else if let Protocol::Ip6(ip) = first {
        core::net::IpAddr::V6(ip)
    } else {
        return None;
    };
    let Some(Protocol::Tcp(port)) = protocols.next() else { return None };
    Some(SocketAddr::new(ip, port))
}

async fn accept_next(listener: &TcpListener, exhausted: &mut bool) -> (TcpStream, SocketAddr) {
    // Bound: waits on incoming TCP connections until one is accepted or the caller cancels the future.
    loop {
        match listener.accept().await {
            Ok(accepted) => {
                *exhausted = false;
                return accepted;
            }
            Err(error) if queued_failure(&error) => {}
            Err(error) => {
                log_accept_error(&error, exhausted);
                tokio::time::sleep(ACCEPT_RETRY).await;
            }
        }
    }
}

/// Accepts the next connection on `listener` and applies the shared client socket policy before
/// handing the socket to the caller.
///
/// Sets `TCP_NODELAY`, `SO_LINGER { onoff: 1, linger: 0 }`, `SO_RCVBUF = 64 KiB` (on the accepted
/// socket, never on the listener so TCP window scale 7 holds), and `send`. Drops any socket whose
/// configuration fails and continues accepting.
pub async fn accept_with(listener: &TcpListener, send: SendCap) -> (TcpStream, SocketAddr) {
    let mut exhausted = false;
    // Bound: waits on incoming TCP connections until one is accepted and configured or cancelled.
    loop {
        let (stream, peer) = accept_next(listener, &mut exhausted).await;
        if let Err(error) = configure_accepted(&stream, send) {
            let cause: &dyn core::error::Error = &error;
            tracing::debug!(error = cause, "dropping socket after option setup failed");
            continue;
        }
        return (stream, peer);
    }
}

fn configure_accepted(stream: &TcpStream, send: SendCap) -> io::Result<()> {
    stream.set_nodelay(true)?;
    sockopt::set_socket_linger(stream, Some(Duration::ZERO))?;
    pin_recv_buffer(stream)?;
    apply_send_cap(stream, send)?;
    Ok(())
}

/// Pins an accepted socket's receive buffer to `SOCKET_BUFFER_BYTES` (64 KiB).
///
/// # Errors
///
/// Returns the OS error if `SO_RCVBUF` cannot be applied.
pub fn pin_recv_buffer(stream: &TcpStream) -> io::Result<()> {
    sockopt::set_socket_recv_buffer_size(stream, SOCKET_BUFFER_BYTES)?;
    Ok(())
}

/// Temporarily raises an accepted socket's receive buffer for a large request body (`> 64 KiB`).
///
/// Callers must call [`pin_recv_buffer`] once the body ends so idle keep-alive sockets return to
/// `SOCKET_BUFFER_BYTES`.
///
/// # Errors
///
/// Returns the OS error if `SO_RCVBUF` cannot be updated.
pub fn unlock_recv_buffer(stream: &TcpStream) -> io::Result<()> {
    sockopt::set_socket_recv_buffer_size(stream, UNLOCKED_RECV_BUFFER_BYTES)?;
    Ok(())
}

fn apply_send_cap(stream: &TcpStream, send: SendCap) -> io::Result<()> {
    match send {
        SendCap::Lowat(bytes) => {
            shukuzo_platform::socket::limit_unsent(stream, u32::try_from(bytes).unwrap_or(u32::MAX))
        }
        SendCap::Buffer(bytes) => {
            sockopt::set_socket_send_buffer_size(stream, bytes)?;
            Ok(())
        }
    }
}

/// What the kernel keeps of a connection's answers until the peer acknowledges them.
///
/// The memory plan holds `PLANNED_SEND_BYTES` of it for every connection. The rest, which a fast
/// line to a peer far away needs, is charged to the budget of the answers. Where that has no room
/// the socket keeps to its planned part until it has.
#[derive(Default)]
pub struct Sent {
    charge: Charge,
    /// Bytes written since the kernel was last asked.
    written: usize,
    /// Whether the socket keeps to its planned part.
    pinned: bool,
    poll: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl Sent {
    /// Nothing sent yet on a connection whose answers `budget` holds.
    pub fn new(budget: &Arc<Budget>) -> Self {
        let charge = budget.charge(0).expect("a budget always holds no bytes");
        Self { charge, ..Self::default() }
    }

    /// Notes that `stream` took `bytes` more.
    pub fn wrote(&mut self, stream: &TcpStream, bytes: usize) {
        self.written += bytes;
        if self.written >= PLANNED_SEND_BYTES {
            self.settle(stream);
        }
    }

    /// Follows the acknowledgements of `stream` while the peer owes more than its planned part.
    pub fn poll_settled(
        &mut self,
        stream: &TcpStream,
        context: &mut Context<'_>,
    ) -> Poll<Infallible> {
        // Bound: each pass waits for the interval, until the peer owes no more than that part.
        while let Some(poll) = &mut self.poll {
            std::task::ready!(poll.as_mut().poll(context));
            self.settle(stream);
        }
        Poll::Pending
    }

    fn settle(&mut self, stream: &TcpStream) {
        let Some(budget) = self.charge.budget() else { return };
        self.written = 0;
        // reason: a socket that cannot say has failed, and its connection ends at the next write.
        let kept = shukuzo_platform::socket::unacknowledged_bytes(stream).unwrap_or(0);
        let beyond = kept.saturating_sub(PLANNED_SEND_BYTES);
        let charged = self.charge.bytes();
        if beyond <= charged {
            self.charge.shrink(charged - beyond);
        } else if let Some(more) = budget.charge_spare(beyond - charged) {
            self.charge.absorb(more);
        } else {
            self.pinned = sockopt::set_socket_send_buffer_size(stream, SOCKET_BUFFER_BYTES).is_ok();
        }
        if beyond == 0 && self.pinned {
            // reason: on kernels without `SO_BUF_LOCK` the socket stays pinned for its life.
            shukuzo_platform::socket::free_send_buffer(stream).unwrap_or(());
            self.pinned = false;
        }
        self.poll = if beyond > 0 { Some(Box::pin(tokio::time::sleep(SENT_POLL))) } else { None };
    }
}

/// Pollable state machine driving a clean TCP half-close (`SHUT_WR`) followed by peer EOF and
/// send-queue drain wait.
///
/// Callers must keep their [`crate::sockets::Socket`] permit alive while polling this state so
/// `SO_LINGER { 1, 0 }` never truncates clean replies while stalled drops still reset immediately
/// with zero TCP orphans.
#[derive(Default)]
pub struct CleanClose {
    peer_eof: bool,
    drained: usize,
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    drain_wait: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl CleanClose {
    /// Drives `SHUT_WR` and waits up to `timeout` for peer EOF and final ACK before returning
    /// `Poll::Ready`.
    pub fn poll(
        &mut self,
        stream: &TcpStream,
        timeout: Duration,
        context: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        let deadline = match self.deadline.as_mut() {
            Some(deadline) => deadline,
            None => {
                // reason: macOS refuses to shut down a socket again that HTTP/2 has shut down.
                rustix::net::shutdown(stream, rustix::net::Shutdown::Write).unwrap_or(());
                self.deadline.insert(Box::pin(tokio::time::sleep(timeout)))
            }
        };
        if deadline.as_mut().poll(context).is_ready() {
            return Poll::Ready(Ok(()));
        }
        let mut scratch = [0_u8; CLEAN_CLOSE_SCRATCH_BYTES];
        // Bound: exits on peer EOF, error, `CLEAN_CLOSE_DRAIN_CAP`, or pending read.
        while !self.peer_eof {
            let Ok(()) = std::task::ready!(stream.poll_read_ready(context)) else {
                return Poll::Ready(Ok(()));
            };
            match stream.try_read(&mut scratch) {
                Ok(0) => {
                    self.peer_eof = true;
                    break;
                }
                Ok(read) => {
                    self.drained = self.drained.saturating_add(read);
                    if self.drained >= CLEAN_CLOSE_DRAIN_CAP {
                        return Poll::Ready(Ok(()));
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) => return Poll::Ready(Ok(())),
            }
        }
        // Bound: polls until the peer ACKs our reply+FIN or `deadline` expires.
        while shukuzo_platform::socket::unacknowledged(stream) {
            let wait = self
                .drain_wait
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(CLEAN_CLOSE_DRAIN_POLL)));
            std::task::ready!(wait.as_mut().poll(context));
            self.drain_wait = None;
            if deadline.as_mut().poll(context).is_ready() {
                return Poll::Ready(Ok(()));
            }
        }
        Poll::Ready(Ok(()))
    }
}

/// Performs a clean half-close (`SHUT_WR`) and waits up to `timeout` for peer EOF.
///
/// Callers must hold their connection permit across this call. Stalled or crashed drops skip this
/// function so `SO_LINGER { 1, 0 }` resets the socket immediately with zero orphans.
pub async fn clean_close(stream: &TcpStream, timeout: Duration) {
    let mut state = CleanClose::default();
    // reason: clean close is best-effort before dropping the socket.
    core::future::poll_fn(|context| state.poll(stream, timeout, context)).await.unwrap_or(());
}

fn log_accept_error(error: &io::Error, exhausted: &mut bool) {
    let cause: &dyn core::error::Error = error;
    if is_descriptor_exhaustion(error) {
        if !*exhausted {
            *exhausted = true;
            tracing::warn!(error = cause, "accept failed: file descriptor limit reached");
        } else {
            tracing::debug!(error = cause, "accept failed: file descriptor limit reached");
        }
    } else {
        tracing::debug!(error = cause, "accept failed");
    }
}

pub(crate) fn is_descriptor_exhaustion(error: &io::Error) -> bool {
    matches!(error.raw_os_error().map(Errno::from_raw_os_error), Some(Errno::MFILE | Errno::NFILE))
}

/// Whether `error` is the failure of one queued connection rather than of the listener.
fn queued_failure(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || shukuzo_platform::socket::is_network_failure(error)
}

#[cfg(test)]
mod tests;
