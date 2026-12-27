// Copyright 2024 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! Shared socket listener between TCP and WebSocket.

use crate::{
    error::{AddressError, DialError, DnsError},
    transport::{common::reach::may_dial, manager::address::AddressSource, MAX_PARALLEL_DIALS},
    PeerId,
};

use futures::{stream, Stream, StreamExt};
use multiaddr::{Multiaddr, Protocol};
use network_interface::{Addr, NetworkInterface, NetworkInterfaceConfig};
use socket2::{Domain, Socket, TcpKeepalive, Type};
use tokio::{
    net::{TcpListener as TokioTcpListener, TcpStream},
    sync::{oneshot, Semaphore},
};

use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, ToSocketAddrs},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// Logging target for the file.
const LOG_TARGET: &str = "litep2p::transport::listener";

/// Backoff delay before retrying accept after a listener-level failure such as `EMFILE`.
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Probes that end a connection whose peer went away without closing it, which is how every
/// connection looks to a machine that wakes from sleep.
const KEEPALIVE: TcpKeepalive = TcpKeepalive::new()
    .with_time(Duration::from_secs(30))
    .with_interval(Duration::from_secs(10))
    .with_retries(3);

/// Number of names of other nodes looked up at the same time.
const MAX_LOOKUPS: usize = 64;

/// A place for every such lookup. The names of the operator are few and do not wait for them.
static LOOKUPS: Semaphore = Semaphore::const_new(MAX_LOOKUPS);

/// Address type.
#[derive(Debug)]
pub enum AddressType {
    /// Socket address.
    Socket(SocketAddr),

    /// DNS address.
    Dns {
        address: String,
        port: u16,
        dns_type: DnsType,
    },
}

/// The DNS type of the address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DnsType {
    /// DNS supports both IPv4 and IPv6.
    Dns,
    /// DNS supports only IPv4.
    Dns4,
    /// DNS supports only IPv6.
    Dns6,
}

impl AddressType {
    /// Resolve the address to every IP address it stands for.
    async fn resolve(self, source: AddressSource) -> Result<Vec<SocketAddr>, DnsError> {
        let (name, port, dns_type) = match self {
            AddressType::Socket(address) => return Ok(vec![address]),
            AddressType::Dns {
                address,
                port,
                dns_type,
            } => (address, port, dns_type),
        };

        let mut addresses = match lookup(name.clone(), port, source).await {
            Ok(addresses) => addresses,
            Err(error) => {
                tracing::debug!(target: LOG_TARGET, ?error, "failed to resolve DNS address `{name}`");
                return Err(DnsError::ResolveError(name));
            }
        };
        addresses.retain(|address| match dns_type {
            DnsType::Dns => true,
            DnsType::Dns4 => address.is_ipv4(),
            DnsType::Dns6 => address.is_ipv6(),
        });
        if addresses.is_empty() {
            return Err(DnsError::IpVersionMismatch);
        }

        Ok(addresses)
    }

    /// Connect to every IP address of the address that may be dialed and keep the first connection.
    pub async fn connect(
        self,
        source: AddressSource,
        dial_addresses: DialAddresses,
        nodelay: bool,
    ) -> Result<TcpStream, DialError> {
        let mut connects = stream::iter(self.resolve(source).await?)
            .filter(|remote| {
                let is_allowed = source == AddressSource::Operator || may_dial(remote.ip());
                std::future::ready(is_allowed)
            })
            .map(|remote| connect(remote, &dial_addresses, nodelay))
            .buffer_unordered(MAX_PARALLEL_DIALS);

        let mut result = Err(AddressError::AddressNotAvailable.into());
        while let Some(connected) = connects.next().await {
            result = connected.map_err(Into::into);
            if result.is_ok() {
                break;
            }
        }
        result
    }
}

/// Ask the system for the addresses of `name`, on a thread of its own: where no name server answers
/// this takes half a minute, for which a runtime that shuts down would wait.
async fn lookup(name: String, port: u16, source: AddressSource) -> io::Result<Vec<SocketAddr>> {
    let place = match source {
        AddressSource::Operator => None,
        _ => Some(LOOKUPS.acquire().await.map_err(io::Error::other)?),
    };
    let (answer, answered) = oneshot::channel();
    std::thread::Builder::new().name("resolver".into()).spawn(move || {
        let _place = place;
        let _ = answer.send((name, port).to_socket_addrs().map(Iterator::collect));
    })?;

    answered.await.map_err(io::Error::other)?
}

/// Connect to `remote_address`, from the listen port if that is possible.
async fn connect(
    remote_address: SocketAddr,
    dial_addresses: &DialAddresses,
    nodelay: bool,
) -> io::Result<TcpStream> {
    let socket = Socket::new(
        Domain::for_address(remote_address),
        Type::STREAM,
        Some(socket2::Protocol::TCP),
    )?;
    if remote_address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.set_nonblocking(true)?;
    socket.set_nodelay(nodelay)?;
    socket.set_tcp_keepalive(&KEEPALIVE)?;

    match dial_addresses.local_dial_address(&remote_address.ip()) {
        Ok(Some(dial_address)) => {
            socket.set_reuse_address(true)?;
            #[cfg(unix)]
            socket.set_reuse_port(true)?;
            socket.bind(&dial_address.into())?;
        }
        Ok(None) => {}
        Err(()) => {
            tracing::debug!(
                target: LOG_TARGET,
                ?remote_address,
                "tcp listener not enabled for remote address, using ephemeral port",
            );
        }
    }

    match socket.connect(&remote_address.into()) {
        Ok(()) => {}
        Err(error) if error.raw_os_error() == Some(libc::EINPROGRESS) => {}
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
        // The last connection from the listen port to this address is not gone yet:
        // `AddrNotAvailable` on Linux, `AddrInUse` on macOS.
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::AddrNotAvailable | io::ErrorKind::AddrInUse
            ) && matches!(dial_addresses, DialAddresses::Reuse { .. }) =>
            return Box::pin(connect(remote_address, &DialAddresses::NoReuse, nodelay)).await,
        Err(error) => return Err(error),
    }

    let stream = TcpStream::from_std(socket.into())?;
    stream.writable().await?;
    match stream.take_error()? {
        Some(error) => Err(error),
        None => Ok(stream),
    }
}

/// Local addresses to use for outbound connections.
#[derive(Clone, Default)]
pub enum DialAddresses {
    /// Reuse port from listen addresses.
    Reuse {
        listen_addresses: Arc<Vec<SocketAddr>>,
    },
    /// Do not reuse port.
    #[default]
    NoReuse,
}

impl DialAddresses {
    /// Get local dial address for an outbound connection.
    pub fn local_dial_address(&self, remote_address: &IpAddr) -> Result<Option<SocketAddr>, ()> {
        match self {
            DialAddresses::Reuse { listen_addresses } => {
                for address in listen_addresses.iter() {
                    if remote_address.is_ipv4() == address.is_ipv4()
                        && remote_address.is_loopback() == address.ip().is_loopback()
                    {
                        if remote_address.is_ipv4() {
                            return Ok(Some(SocketAddr::new(
                                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                                address.port(),
                            )));
                        } else {
                            return Ok(Some(SocketAddr::new(
                                IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                                address.port(),
                            )));
                        }
                    }
                }

                Err(())
            }
            DialAddresses::NoReuse => Ok(None),
        }
    }
}

/// Socket listening to zero or more addresses.
pub struct SocketListener {
    /// Listeners.
    listeners: Vec<TokioTcpListener>,
    /// The index in the listeners from which the polling is resumed.
    poll_index: usize,
    /// Backoff sleep armed after a listener-level accept failure (e.g. `EMFILE`/`ENFILE`).
    retry_sleep: Option<Pin<Box<tokio::time::Sleep>>>,
    /// Tracks whether an active descriptor-exhaustion episode has already logged at `warn`.
    exhausted: bool,
}

/// Trait to convert between `Multiaddr` and `SocketAddr`.
pub trait GetSocketAddr {
    /// Convert `Multiaddr` to `SocketAddr`.
    ///
    /// # Note
    ///
    /// This method is called from two main code paths:
    ///  - When creating a new `SocketListener` to bind to a specific address.
    ///  - When dialing a new connection to a remote address.
    ///
    /// The `AddressType` is either `SocketAddr` or a `Dns` address.
    /// For the `Dns` the concrete IP address is resolved later in our code.
    ///
    /// The `PeerId` is optional and may not be present.
    fn multiaddr_to_socket_address(
        address: &Multiaddr,
    ) -> Result<(AddressType, Option<PeerId>), AddressError>;

    /// Convert concrete `SocketAddr` to `Multiaddr`.
    fn socket_address_to_multiaddr(address: &SocketAddr) -> Multiaddr;
}

/// TCP helper to convert between `Multiaddr` and `SocketAddr`.
pub struct TcpAddress;

impl GetSocketAddr for TcpAddress {
    fn multiaddr_to_socket_address(
        address: &Multiaddr,
    ) -> Result<(AddressType, Option<PeerId>), AddressError> {
        multiaddr_to_socket_address(address, SocketListenerType::Tcp)
    }

    fn socket_address_to_multiaddr(address: &SocketAddr) -> Multiaddr {
        Multiaddr::empty()
            .with(Protocol::from(address.ip()))
            .with(Protocol::Tcp(address.port()))
    }
}

/// WebSocket helper to convert between `Multiaddr` and `SocketAddr`.
pub struct WebSocketAddress;

impl GetSocketAddr for WebSocketAddress {
    fn multiaddr_to_socket_address(
        address: &Multiaddr,
    ) -> Result<(AddressType, Option<PeerId>), AddressError> {
        multiaddr_to_socket_address(address, SocketListenerType::WebSocket)
    }

    fn socket_address_to_multiaddr(address: &SocketAddr) -> Multiaddr {
        Multiaddr::empty()
            .with(Protocol::from(address.ip()))
            .with(Protocol::Tcp(address.port()))
            .with(Protocol::Ws(std::borrow::Cow::Borrowed("/")))
    }
}

impl SocketListener {
    /// Create new [`SocketListener`]
    pub fn new<T: GetSocketAddr>(
        addresses: Vec<Multiaddr>,
        reuse_port: bool,
        nodelay: bool,
    ) -> (Self, Vec<Multiaddr>, DialAddresses) {
        let (listeners, listen_addresses): (_, Vec<Vec<_>>) = addresses
            .into_iter()
            .filter_map(|address| {
                let address = match T::multiaddr_to_socket_address(&address).ok()?.0 {
                    AddressType::Dns { address, port, .. } => {
                        tracing::debug!(
                            target: LOG_TARGET,
                            ?address,
                            ?port,
                            "dns not supported as bind address"
                        );

                        return None;
                    }
                    AddressType::Socket(address) => address,
                };

                let socket = if address.is_ipv4() {
                    Socket::new(Domain::IPV4, Type::STREAM, Some(socket2::Protocol::TCP)).ok()?
                } else {
                    let socket =
                        Socket::new(Domain::IPV6, Type::STREAM, Some(socket2::Protocol::TCP))
                            .ok()?;
                    socket.set_only_v6(true).ok()?;
                    socket
                };

                socket.set_nodelay(nodelay).ok()?;
                socket.set_nonblocking(true).ok()?;
                socket.set_reuse_address(true).ok()?;
                #[cfg(unix)]
                if reuse_port {
                    socket.set_reuse_port(true).ok()?;
                }
                socket.bind(&address.into()).ok()?;
                socket.listen(1024).ok()?;

                let socket: std::net::TcpListener = socket.into();
                let listener = TokioTcpListener::from_std(socket).ok()?;
                let local_address = listener.local_addr().ok()?;

                let listen_addresses = if address.ip().is_unspecified() {
                    match NetworkInterface::show() {
                        Ok(ifaces) => ifaces
                            .into_iter()
                            .flat_map(|record| {
                                record.addr.into_iter().filter_map(|iface_address| {
                                    match (iface_address, address.is_ipv4()) {
                                        (Addr::V4(inner), true)
                                            if !inner.ip.is_link_local() =>
                                            Some(SocketAddr::new(
                                                IpAddr::V4(inner.ip),
                                                local_address.port(),
                                            )),
                                        (Addr::V6(inner), false)
                                            if !inner.ip.is_unicast_link_local() =>
                                            Some(SocketAddr::new(
                                                IpAddr::V6(inner.ip),
                                                local_address.port(),
                                            )),
                                        _ => None,
                                    }
                                })
                            })
                            .collect(),
                        Err(error) => {
                            tracing::warn!(
                                target: LOG_TARGET,
                                ?error,
                                "failed to fetch network interfaces",
                            );

                            return None;
                        }
                    }
                } else {
                    vec![local_address]
                };

                Some((listener, listen_addresses))
            })
            .unzip();

        let listen_addresses = listen_addresses.into_iter().flatten().collect::<Vec<_>>();
        let listen_multi_addresses =
            listen_addresses.iter().map(T::socket_address_to_multiaddr).collect();

        let dial_addresses = if reuse_port {
            DialAddresses::Reuse {
                listen_addresses: Arc::new(listen_addresses),
            }
        } else {
            DialAddresses::NoReuse
        };

        (
            Self {
                listeners,
                poll_index: 0,
                retry_sleep: None,
                exhausted: false,
            },
            listen_multi_addresses,
            dial_addresses,
        )
    }
}

/// The type of the socket listener.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SocketListenerType {
    /// Listener for TCP.
    Tcp,
    /// Listener for WebSocket.
    WebSocket,
}

/// Extract socket address and `PeerId`, if found, from `address`.
fn multiaddr_to_socket_address(
    address: &Multiaddr,
    ty: SocketListenerType,
) -> Result<(AddressType, Option<PeerId>), AddressError> {
    tracing::trace!(target: LOG_TARGET, ?address, "parse multi address");

    let mut iter = address.iter();
    // Small helper to handle DNS types.
    let handle_dns_type =
        |address: String, dns_type: DnsType, protocol: Option<Protocol>| match protocol {
            Some(Protocol::Tcp(port)) => Ok(AddressType::Dns {
                address,
                port,
                dns_type,
            }),
            protocol => {
                tracing::error!(
                    target: LOG_TARGET,
                    ?protocol,
                    "invalid transport protocol, expected `Tcp`",
                );
                Err(AddressError::InvalidProtocol)
            }
        };

    let socket_address = match iter.next() {
        Some(Protocol::Ip6(address)) => match iter.next() {
            Some(Protocol::Tcp(port)) =>
                AddressType::Socket(SocketAddr::new(IpAddr::V6(address), port)),
            protocol => {
                tracing::error!(
                    target: LOG_TARGET,
                    ?protocol,
                    "invalid transport protocol, expected `Tcp`",
                );
                return Err(AddressError::InvalidProtocol);
            }
        },
        Some(Protocol::Ip4(address)) => match iter.next() {
            Some(Protocol::Tcp(port)) =>
                AddressType::Socket(SocketAddr::new(IpAddr::V4(address), port)),
            protocol => {
                tracing::error!(
                    target: LOG_TARGET,
                    ?protocol,
                    "invalid transport protocol, expected `Tcp`",
                );
                return Err(AddressError::InvalidProtocol);
            }
        },
        Some(Protocol::Dns(address)) => handle_dns_type(address.into(), DnsType::Dns, iter.next())?,
        Some(Protocol::Dns4(address)) =>
            handle_dns_type(address.into(), DnsType::Dns4, iter.next())?,
        Some(Protocol::Dns6(address)) =>
            handle_dns_type(address.into(), DnsType::Dns6, iter.next())?,
        protocol => {
            tracing::error!(target: LOG_TARGET, ?protocol, "invalid transport protocol");
            return Err(AddressError::InvalidProtocol);
        }
    };

    match ty {
        SocketListenerType::Tcp => (),
        SocketListenerType::WebSocket => {
            // verify that `/ws`/`/wss` is part of the multi address
            match iter.next() {
                Some(Protocol::Ws(_address)) => {}
                Some(Protocol::Wss(_address)) => {}
                protocol => {
                    tracing::error!(
                        target: LOG_TARGET,
                        ?protocol,
                        "invalid protocol, expected `Ws` or `Wss`"
                    );
                    return Err(AddressError::InvalidProtocol);
                }
            };
        }
    }

    let maybe_peer = match iter.next() {
        Some(Protocol::P2p(multihash)) =>
            Some(PeerId::from_multihash(multihash).map_err(AddressError::InvalidPeerId)?),
        None => None,
        protocol => {
            tracing::error!(
                target: LOG_TARGET,
                ?protocol,
                "invalid protocol, expected `P2p` or `None`"
            );
            return Err(AddressError::InvalidProtocol);
        }
    };

    Ok((socket_address, maybe_peer))
}

fn configure_accepted_socket(stream: &TcpStream) -> io::Result<()> {
    let sock = socket2::SockRef::from(stream);
    sock.set_linger(Some(Duration::ZERO))?;
    sock.set_tcp_keepalive(&KEEPALIVE)
}

/// Upper bound spent waiting for peer EOF and send-queue ACK on a clean disconnect before
/// dropping the socket (which triggers `SO_LINGER { 1, 0 }` RST with zero TCP orphans).
const CLEAN_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) async fn graceful_shutdown<
    T: futures::AsyncRead + futures::AsyncWrite + Send + Unpin + 'static,
>(
    control: &crate::yamux::Control,
    connection: &mut crate::yamux::ControlledConnection<T>,
) {
    let mut control = control.clone();
    let _ = tokio::time::timeout(CLEAN_SHUTDOWN_TIMEOUT, async {
        let close = control.close();
        let drive = async {
            while let Some(Ok(_)) = futures::StreamExt::next(connection).await {}
        };
        futures::pin_mut!(close, drive);
        let _ = futures::future::select(close, drive).await;
    })
    .await;
}

const CLEAN_CLOSE_DRAIN_CAP: usize = 256 * 1024;
const CLEAN_CLOSE_SCRATCH_BYTES: usize = 256;
const CLEAN_CLOSE_DRAIN_POLL: Duration = Duration::from_millis(5);

#[cfg(target_os = "linux")]
pub(crate) fn tcp_send_queue_unacked(stream: &TcpStream) -> bool {
    stream.peer_addr().is_ok()
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn tcp_send_queue_unacked(_stream: &TcpStream) -> bool {
    false
}

/// Pollable clean-close state shared by TCP and WebSocket transports: sends `SHUT_WR`, drains
/// until peer EOF (bounded), and on Linux waits for `LAST_ACK`/`CLOSING` to reach `TCP_CLOSE`
/// (`peer_addr() == ENOTCONN`) so `SO_LINGER { 1, 0 }` never truncates an honest peer's reply.
#[derive(Default)]
pub(crate) struct CleanCloseState {
    shutdown: bool,
    peer_eof: bool,
    drained: usize,
    drain_wait: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl std::fmt::Debug for CleanCloseState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CleanCloseState")
            .field("shutdown", &self.shutdown)
            .field("peer_eof", &self.peer_eof)
            .field("drained", &self.drained)
            .finish()
    }
}

impl CleanCloseState {
    pub(crate) fn poll<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
        &mut self,
        stream: &mut S,
        send_queue_unacked: impl Fn(&S) -> bool,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.shutdown {
            if futures::ready!(Pin::new(&mut *stream).poll_shutdown(cx)).is_err() {
                return Poll::Ready(Ok(()));
            }
            self.shutdown = true;
        }

        let mut scratch = [0_u8; CLEAN_CLOSE_SCRATCH_BYTES];
        while !self.peer_eof {
            let mut buffer = tokio::io::ReadBuf::new(&mut scratch);
            match futures::ready!(Pin::new(&mut *stream).poll_read(cx, &mut buffer)) {
                Ok(()) => {
                    let read = buffer.filled().len();
                    if read == 0 {
                        self.peer_eof = true;
                    } else {
                        self.drained = self.drained.saturating_add(read);
                        if self.drained >= CLEAN_CLOSE_DRAIN_CAP {
                            return Poll::Ready(Ok(()));
                        }
                    }
                }
                Err(_) => return Poll::Ready(Ok(())),
            }
        }

        while send_queue_unacked(stream) {
            let wait = self
                .drain_wait
                .get_or_insert_with(|| Box::pin(tokio::time::sleep(CLEAN_CLOSE_DRAIN_POLL)));
            futures::ready!(wait.as_mut().poll(cx));
            wait.as_mut().reset(tokio::time::Instant::now() + CLEAN_CLOSE_DRAIN_POLL);
        }

        Poll::Ready(Ok(()))
    }
}

/// `Compat<TcpStream>` wrapper whose `AsyncWrite::poll_close` drives [`CleanCloseState`] on
/// accepted sockets so clean disconnects never trigger `SO_LINGER { 1, 0 }` RST while data is in
/// flight.
pub(crate) struct CleanCloseTcp {
    io: tokio_util::compat::Compat<TcpStream>,
    close: Option<CleanCloseState>,
}

impl CleanCloseTcp {
    pub(crate) fn new(io: tokio_util::compat::Compat<TcpStream>, inbound: bool) -> Self {
        Self {
            io,
            close: inbound.then(CleanCloseState::default),
        }
    }
}

impl futures::AsyncRead for CleanCloseTcp {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl futures::AsyncWrite for CleanCloseTcp {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        match this.close.as_mut() {
            Some(close) => close.poll(this.io.get_mut(), tcp_send_queue_unacked, cx),
            None => Pin::new(&mut this.io).poll_close(cx),
        }
    }
}

fn is_descriptor_exhaustion(error: &io::Error) -> bool {
    matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE))
}

fn is_queued_connection_error(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    ) || is_linux_queued_network_error(error.raw_os_error())
}

#[cfg(target_os = "linux")]
fn is_linux_queued_network_error(errno: Option<i32>) -> bool {
    matches!(
        errno,
        Some(
            libc::EPERM
                | libc::ENETDOWN
                | libc::EPROTO
                | libc::ENOPROTOOPT
                | libc::EHOSTDOWN
                | libc::ENONET
                | libc::EHOSTUNREACH
                | libc::EOPNOTSUPP
                | libc::ENETUNREACH
        )
    )
}

#[cfg(not(target_os = "linux"))]
fn is_linux_queued_network_error(_errno: Option<i32>) -> bool {
    false
}

impl Stream for SocketListener {
    type Item = io::Result<(TcpStream, SocketAddr)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.listeners.is_empty() {
            return Poll::Pending;
        }

        let len = self.listeners.len();
        loop {
            if let Some(sleep) = self.retry_sleep.as_mut() {
                futures::ready!(sleep.as_mut().poll(cx));
                self.retry_sleep = None;
            }

            let mut made_progress = false;
            for index in 0..len {
                let current = (self.poll_index + index) % len;
                let listener = &mut self.listeners[current];

                match listener.poll_accept(cx) {
                    Poll::Pending => {}
                    Poll::Ready(Err(error)) if is_queued_connection_error(&error) => {
                        self.poll_index = (current + 1) % len;
                        made_progress = true;
                        break;
                    }
                    Poll::Ready(Err(error)) => {
                        self.poll_index = (current + 1) % len;
                        if is_descriptor_exhaustion(&error) {
                            if !self.exhausted {
                                self.exhausted = true;
                                tracing::warn!(
                                    target: LOG_TARGET,
                                    ?error,
                                    "P2P accept failed: file descriptor limit reached; retrying",
                                );
                            } else {
                                tracing::debug!(
                                    target: LOG_TARGET,
                                    ?error,
                                    "P2P accept failed: file descriptor limit reached; retrying",
                                );
                            }
                        } else {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?error,
                                "P2P accept failed; backing off before retry",
                            );
                        }
                        self.retry_sleep = Some(Box::pin(tokio::time::sleep(ACCEPT_RETRY_DELAY)));
                        made_progress = true;
                        break;
                    }
                    Poll::Ready(Ok((stream, address))) => {
                        self.poll_index = (current + 1) % len;
                        self.exhausted = false;
                        if let Err(error) = configure_accepted_socket(&stream) {
                            tracing::debug!(
                                target: LOG_TARGET,
                                ?error,
                                ?address,
                                "dropping accepted P2P socket after option setup failed",
                            );
                            made_progress = true;
                            break;
                        }
                        return Poll::Ready(Some(Ok((stream, address))));
                    }
                }
            }

            if !made_progress {
                self.poll_index = (self.poll_index + 1) % len;
                return Poll::Pending;
            }
        }
    }
}

#[cfg(test)]
pub(crate) async fn assert_slot_released_on_substream_without_permit<T, F>(
    connection_id: crate::types::ConnectionId,
    mut dialer_control: crate::yamux::Control,
    mut dialer_stream: crate::yamux::ControlledConnection<T>,
    start: impl FnOnce(crate::protocol::ProtocolSet) -> F,
) where
    T: futures::AsyncRead + futures::AsyncWrite + Send + Unpin + 'static,
    F: Future<Output = crate::Result<()>> + Send + 'static,
{
    use crate::{
        codec::ProtocolCodec,
        protocol::{InnerTransportEvent, ProtocolSet},
        transport::manager::{ProtocolContext, TransportManagerEvent},
        types::protocol::ProtocolName,
    };
    use futures::StreamExt;
    use std::{collections::HashMap, sync::atomic::AtomicUsize};
    use tokio::sync::mpsc::channel;

    let (mgr_tx, mut mgr_rx) = channel(16);
    let (proto_tx, mut proto_rx) = channel(16);
    let mut protocols = HashMap::new();
    protocols.insert(
        ProtocolName::from("/test/1"),
        ProtocolContext {
            tx: proto_tx,
            codec: ProtocolCodec::Unspecified,
            fallback_names: Vec::new(),
        },
    );
    let protocol_set = ProtocolSet::new(connection_id, mgr_tx, Arc::new(AtomicUsize::new(0)), protocols);
    let task = tokio::spawn(start(protocol_set));

    // Drop the protocol handle so `try_get_permit()` returns `None` on the next inbound substream.
    match proto_rx.recv().await {
        Some(InnerTransportEvent::ConnectionEstablished { sender, .. }) => drop(sender),
        other => panic!("expected ConnectionEstablished, got {other:?}"),
    }

    let dialer_drive = tokio::spawn(async move {
        let open = async move {
            let _ = dialer_control.open_stream().await;
        };
        let poll = async move {
            while dialer_stream.next().await.is_some() {}
        };
        tokio::join!(open, poll);
    });

    let _ = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("connection task must exit")
        .unwrap();
    dialer_drive.abort();

    let event = tokio::time::timeout(Duration::from_secs(2), mgr_rx.recv())
        .await
        .expect("ConnectionClosed must be reported")
        .expect("mgr channel open");
    assert!(matches!(
        event,
        TransportManagerEvent::ConnectionClosed { connection, .. } if connection == connection_id
    ));
    assert!(mgr_rx.try_recv().is_err(), "ConnectionClosed must be reported at most once");
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;

    #[test]
    fn parse_multiaddresses_tcp() {
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/tcp/8888".parse().expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/tcp/8888".parse().expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/tcp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/tcp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/udp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/udp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::Tcp,
        )
        .is_err());
    }

    #[test]
    fn parse_multiaddresses_websocket() {
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/tcp/8888/ws".parse().expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/tcp/8888/ws".parse().expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/tcp/8888/ws/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/tcp/8888/ws/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/udp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/udp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/ip4/127.0.0.1/tcp/8888/ws/utp".parse().expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/ip6/::1/tcp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/dns/hello.world/tcp/8888/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
            SocketListenerType::WebSocket,
        )
        .is_err());
        assert!(multiaddr_to_socket_address(
            &"/dns6/hello.world/tcp/8888/ws/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress")
                ,SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/dns4/hello.world/tcp/8888/ws/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
                SocketListenerType::WebSocket,
        )
        .is_ok());
        assert!(multiaddr_to_socket_address(
            &"/dns6/hello.world/tcp/8888/ws/p2p/12D3KooWT2ouvz5uMmCvHJGzAGRHiqDts5hzXR7NdoQ27pGdzp9Q"
                .parse()
                .expect("valid multiaddress"),
                SocketListenerType::WebSocket,
        )
        .is_ok());
    }

    #[tokio::test]
    async fn no_listeners_tcp() {
        let (mut listener, _, _) = SocketListener::new::<TcpAddress>(Vec::new(), true, false);

        futures::future::poll_fn(|cx| match listener.poll_next_unpin(cx) {
            Poll::Pending => Poll::Ready(()),
            event => panic!("unexpected event: {event:?}"),
        })
        .await;
    }

    #[tokio::test]
    async fn no_listeners_websocket() {
        let (mut listener, _, _) = SocketListener::new::<WebSocketAddress>(Vec::new(), true, false);

        futures::future::poll_fn(|cx| match listener.poll_next_unpin(cx) {
            Poll::Pending => Poll::Ready(()),
            event => panic!("unexpected event: {event:?}"),
        })
        .await;
    }

    #[tokio::test]
    async fn one_listener_tcp() {
        let address: Multiaddr = "/ip6/::1/tcp/0".parse().unwrap();
        let (mut listener, listen_addresses, _) =
            SocketListener::new::<TcpAddress>(vec![address.clone()], true, false);

        let Some(Protocol::Tcp(port)) = listen_addresses.first().unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        let (res1, res2) =
            tokio::join!(listener.next(), TcpStream::connect(format!("[::1]:{port}")));

        assert!(res1.unwrap().is_ok() && res2.is_ok());
    }

    #[tokio::test]
    async fn one_listener_websocket() {
        let address: Multiaddr = "/ip6/::1/tcp/0/ws".parse().unwrap();
        let (mut listener, listen_addresses, _) =
            SocketListener::new::<WebSocketAddress>(vec![address.clone()], true, false);
        let Some(Protocol::Tcp(port)) = listen_addresses.first().unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        let (res1, res2) =
            tokio::join!(listener.next(), TcpStream::connect(format!("[::1]:{port}")));

        assert!(res1.unwrap().is_ok() && res2.is_ok());
    }

    #[tokio::test]
    async fn silent_ip_address_of_a_name_delays_nothing() {
        let (v4, v6) = (Ipv4Addr::LOCALHOST.into(), Ipv6Addr::LOCALHOST.into());
        for (silent, answering) in [(v4, v6), (v6, v4)] {
            let bind = |ip: IpAddr, port, backlog| {
                let address = SocketAddr::from((ip, port));
                let socket = Socket::new(Domain::for_address(address), Type::STREAM, None).unwrap();
                socket.bind(&address.into()).unwrap();
                socket.listen(backlog).unwrap();
                socket
            };
            let listener = bind(answering, 0, 128);
            let port = listener.local_addr().unwrap().as_socket().unwrap().port();

            // It stops to answer once its queue of connections is full.
            let _silent = bind(silent, port, 1);
            let mut queue = Vec::new();
            while let Ok(stream) = tokio::time::timeout(
                Duration::from_millis(200),
                TcpStream::connect((silent, port)),
            )
            .await
            {
                queue.push(stream.unwrap());
            }

            let address = format!("/dns/localhost/tcp/{port}").parse().unwrap();
            let (address, _) = TcpAddress::multiaddr_to_socket_address(&address).unwrap();
            let connect = address.connect(AddressSource::Peer, DialAddresses::NoReuse, false);
            let stream = tokio::time::timeout(Duration::from_millis(500), connect).await;
            let stream = stream.expect("`localhost` stands for both addresses");
            assert_eq!(stream.unwrap().peer_addr().unwrap().ip(), answering);
        }
    }

    #[tokio::test]
    async fn names_of_other_nodes_wait_for_a_place_to_be_looked_up() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let address = format!("/dns4/localhost/tcp/{port}").parse().unwrap();
        let connect = |source| {
            let (address, _) = TcpAddress::multiaddr_to_socket_address(&address).unwrap();
            address.connect(source, DialAddresses::NoReuse, false)
        };

        let places = LOOKUPS.acquire_many(MAX_LOOKUPS as u32).await.unwrap();
        connect(AddressSource::Operator).await.unwrap();
        let connect = connect(AddressSource::Peer);
        tokio::pin!(connect);
        assert!(tokio::time::timeout(Duration::from_millis(100), &mut connect).await.is_err());
        drop(places);
        connect.await.unwrap();
    }

    #[tokio::test]
    async fn private_address_of_no_attached_network_is_not_dialed() {
        let address = AddressType::Socket("192.0.2.1:30333".parse().unwrap());
        assert!(matches!(
            address.connect(AddressSource::Peer, DialAddresses::NoReuse, false).await,
            Err(DialError::AddressError(AddressError::AddressNotAvailable)),
        ));
    }

    #[tokio::test]
    async fn two_listeners_tcp() {
        let address1: Multiaddr = "/ip6/::1/tcp/0".parse().unwrap();
        let address2: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
        let (mut listener, listen_addresses, _) =
            SocketListener::new::<TcpAddress>(vec![address1, address2], true, false);
        let Some(Protocol::Tcp(port1)) = listen_addresses.first().unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        let Some(Protocol::Tcp(port2)) =
            listen_addresses.iter().nth(1).unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        tokio::spawn(async move { while let Some(_) = listener.next().await {} });

        let (res1, res2) = tokio::join!(
            TcpStream::connect(format!("[::1]:{port1}")),
            TcpStream::connect(format!("127.0.0.1:{port2}"))
        );

        assert!(res1.is_ok() && res2.is_ok());
    }

    #[tokio::test]
    async fn two_listeners_websocket() {
        let address1: Multiaddr = "/ip6/::1/tcp/0/ws".parse().unwrap();
        let address2: Multiaddr = "/ip4/127.0.0.1/tcp/0/ws".parse().unwrap();
        let (mut listener, listen_addresses, _) =
            SocketListener::new::<WebSocketAddress>(vec![address1, address2], true, false);

        let Some(Protocol::Tcp(port1)) = listen_addresses.first().unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        let Some(Protocol::Tcp(port2)) =
            listen_addresses.iter().nth(1).unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };

        tokio::spawn(async move { while let Some(_) = listener.next().await {} });

        let (res1, res2) = tokio::join!(
            TcpStream::connect(format!("[::1]:{port1}")),
            TcpStream::connect(format!("127.0.0.1:{port2}"))
        );

        assert!(res1.is_ok() && res2.is_ok());
    }

    #[tokio::test]
    async fn local_dial_address() {
        let dial_addresses = DialAddresses::Reuse {
            listen_addresses: Arc::new(vec![
                "[2001:7d0:84aa:3900:2a5d:9e85::]:8888".parse().unwrap(),
                "92.168.127.1:9999".parse().unwrap(),
            ]),
        };

        assert_eq!(
            dial_addresses.local_dial_address(&IpAddr::V4(Ipv4Addr::new(192, 168, 0, 1))),
            Ok(Some(SocketAddr::new(
                IpAddr::V4(Ipv4Addr::UNSPECIFIED),
                9999
            ))),
        );

        assert_eq!(
            dial_addresses.local_dial_address(&IpAddr::V6(Ipv6Addr::new(0, 1, 2, 3, 4, 5, 6, 7))),
            Ok(Some(SocketAddr::new(
                IpAddr::V6(Ipv6Addr::UNSPECIFIED),
                8888
            ))),
        );
    }

    #[tokio::test]
    async fn accepted_socket_sets_linger_and_leaves_its_buffer_to_the_kernel() {
        let address: Multiaddr = "/ip4/127.0.0.1/tcp/0".parse().unwrap();
        let (mut listener, listen_addresses, _) =
            SocketListener::new::<TcpAddress>(vec![address], true, true);
        let Some(Protocol::Tcp(port)) = listen_addresses.first().unwrap().clone().iter().nth(1)
        else {
            panic!("invalid address");
        };
        let (accepted, client) =
            tokio::join!(listener.next(), TcpStream::connect(format!("127.0.0.1:{port}")));
        let _client = client.unwrap();
        let (stream, _) = accepted.unwrap().unwrap();
        let sock = socket2::SockRef::from(&stream);
        assert_eq!(sock.linger().unwrap(), Some(Duration::ZERO));
        assert!(sock.keepalive().unwrap());
        assert_eq!(sock.keepalive_time().unwrap(), Duration::from_secs(30));

        let plain = TokioTcpListener::bind("127.0.0.1:0").await.unwrap();
        let (accepted, client) = tokio::join!(
            plain.accept(),
            TcpStream::connect(plain.local_addr().unwrap())
        );
        let _client = client.unwrap();
        assert_eq!(
            sock.recv_buffer_size().unwrap(),
            socket2::SockRef::from(&accepted.unwrap().0).recv_buffer_size().unwrap(),
        );
        assert!(is_descriptor_exhaustion(&io::Error::from_raw_os_error(libc::EMFILE)));
        assert!(is_descriptor_exhaustion(&io::Error::from_raw_os_error(libc::ENFILE)));
    }

    #[test]
    fn clean_close_ignores_shutdown_error() {
        struct AlreadyClosed;

        impl tokio::io::AsyncRead for AlreadyClosed {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        impl tokio::io::AsyncWrite for AlreadyClosed {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Err(io::Error::from_raw_os_error(libc::ENOTCONN)))
            }
        }

        let mut state = CleanCloseState::default();
        let mut io = AlreadyClosed;
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(matches!(state.poll(&mut io, |_| false, &mut cx), Poll::Ready(Ok(()))));
    }
}
