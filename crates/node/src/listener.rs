//! TCP listeners of the node's servers.

use core::net::SocketAddr;
use core::time::Duration;
use std::io;
use std::os::fd::OwnedFd;

use rustix::io::Errno;
use rustix::net::{AddressFamily, SocketType};
use sc_network::Multiaddr;
use sc_network::multiaddr::Protocol;
use tokio::net::{TcpListener, TcpStream};

/// The wait before accepting again after a failure of the listener itself, such as descriptor
/// exhaustion, as axum's server waits.
const ACCEPT_RETRY: Duration = Duration::from_secs(1);

/// A TCP socket reserved at its address, not yet listening.
#[derive(Debug)]
pub struct Socket(OwnedFd);

impl Socket {
    /// The address the socket bound, with a port of 0 resolved.
    ///
    /// # Errors
    ///
    /// Returns the OS error if the bound address cannot be read.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(SocketAddr::try_from(rustix::net::getsockname(&self.0)?)?)
    }
}

/// Whether a listener may be left out when the host has no interface for its address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Presence {
    /// The listener is left out as `None` where the address is unavailable.
    Optional,
    /// Every refusal is an error.
    Required,
}

/// Reserves the `name` socket at `address`, which `flag` sets, bound as mio's `TcpListener::bind`
/// binds one, without listening.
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
) -> io::Result<Option<Socket>> {
    match reserve(address) {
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

/// Starts listening on a reserved socket, returning a non-blocking standard listener ready to
/// register with a Tokio runtime (`TcpListener::from_std`).
///
/// The kernel bounds the accept queue (`net.core.somaxconn` on Linux).
///
/// # Errors
///
/// Returns the OS error if listening fails.
pub fn listen(socket: Socket, service: &str) -> io::Result<std::net::TcpListener> {
    if let Err(error) = rustix::net::listen(&socket.0, i32::MAX) {
        let error = io::Error::from_raw_os_error(error.raw_os_error());
        return match socket.local_addr() {
            Ok(address) => {
                // plainstyle-allow(io-error-constructor): returning the raw OS error would drop the bound address
                Err(io::Error::new(
                    error.kind(),
                    format!("listen for {service} at {address}: {error}"),
                ))
            }
            Err(_) => Err(error),
        };
    }
    let listener = std::net::TcpListener::from(socket.0);
    listener.set_nonblocking(true)?;
    Ok(listener)
}

fn reserve(address: &SocketAddr) -> io::Result<Socket> {
    let domain = match address {
        SocketAddr::V4(_) => AddressFamily::INET,
        SocketAddr::V6(_) => AddressFamily::INET6,
    };
    let socket = rustix::net::socket(domain, SocketType::STREAM, None)?;
    rustix::io::fcntl_setfd(&socket, rustix::io::FdFlags::CLOEXEC)?;
    if address.is_ipv6() {
        rustix::net::sockopt::set_ipv6_v6only(&socket, true)?;
    }
    rustix::net::sockopt::set_socket_reuseaddr(&socket, true)?;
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

/// Accepts the next connection on `listener`.
///
/// Skips failed queued connections at once. Other failures, including descriptor exhaustion,
/// delay the next attempt by `ACCEPT_RETRY`.
pub async fn accept(listener: &TcpListener) -> (TcpStream, SocketAddr) {
    // Bound: waits on incoming TCP connections until one is accepted or the caller cancels the future.
    loop {
        let waiting = match listener.accept().await {
            Ok(accepted) => return accepted,
            Err(error) => retry(&error),
        };
        waiting.await;
    }
}

/// Returns at once for the failure of one queued connection. A listener failure is logged and
/// released before its retry waits.
fn retry(error: &io::Error) -> impl Future<Output = ()> + use<> {
    let wait = !queued_failure(error);
    if wait {
        let cause: &dyn core::error::Error = error;
        tracing::debug!(error = cause, "accept failed");
    }
    async move {
        if wait {
            tokio::time::sleep(ACCEPT_RETRY).await;
        }
    }
}

/// Whether `error` is the failure of one queued connection rather than of the listener.
fn queued_failure(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || queued_network_failure(error.raw_os_error().map(Errno::from_raw_os_error))
}

// reason: the Linux kernel reports queued-connection network and firewall failures on the listener.
#[cfg(target_os = "linux")]
fn queued_network_failure(errno: Option<Errno>) -> bool {
    matches!(
        errno,
        Some(
            Errno::PERM
                | Errno::NETDOWN
                | Errno::PROTO
                | Errno::NOPROTOOPT
                | Errno::HOSTDOWN
                | Errno::NONET
                | Errno::HOSTUNREACH
                | Errno::OPNOTSUPP
                | Errno::NETUNREACH
        )
    )
}

#[cfg(not(target_os = "linux"))]
fn queued_network_failure(_errno: Option<Errno>) -> bool {
    false
}

#[cfg(test)]
mod tests;
