use core::time::Duration;
use std::io;
use std::sync::Arc;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};

use crate::listener::{self, Presence, SendCap};
use crate::sockets::Sockets;

/// Descriptor exhaustion and every other failure of the listener are not skipped as queued
/// connection failures.
#[test]
fn listener_errors_wait_before_retrying() {
    for kind in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::Interrupted,
    ] {
        assert!(
            listener::queued_failure(&kind.into()),
            "a queued connection's {kind:?} was treated as a listener error"
        );
    }
    #[cfg(target_os = "linux")]
    for error in [
        rustix::io::Errno::PERM,
        rustix::io::Errno::NETDOWN,
        rustix::io::Errno::PROTO,
        rustix::io::Errno::NOPROTOOPT,
        rustix::io::Errno::HOSTDOWN,
        rustix::io::Errno::NONET,
        rustix::io::Errno::HOSTUNREACH,
        rustix::io::Errno::OPNOTSUPP,
        rustix::io::Errno::NETUNREACH,
    ] {
        let error = io::Error::from_raw_os_error(error.raw_os_error());
        assert!(listener::queued_failure(&error));
    }
    let failures = [
        rustix::io::Errno::MFILE,
        rustix::io::Errno::NFILE,
        rustix::io::Errno::NOBUFS,
        rustix::io::Errno::NOMEM,
    ]
    .map(|error| io::Error::from_raw_os_error(error.raw_os_error()));
    let permission_denied = io::Error::new(io::ErrorKind::PermissionDenied, "listener");
    for error in failures.into_iter().chain([permission_denied]) {
        assert!(
            !listener::queued_failure(&error),
            "an accept error was treated as a queued connection failure: {error}"
        );
    }
}

#[test]
fn a_reserved_p2p_socket_is_bound_without_listening() {
    let socket = listener::p2p("--port", &"127.0.0.1:0".parse().unwrap(), Presence::Required)
        .unwrap()
        .unwrap();
    let reserved = std::net::TcpListener::from(socket.0);
    assert_ne!(reserved.local_addr().unwrap().port(), 0);
    reserved.set_nonblocking(true).unwrap();
    assert_eq!(rustix::net::accept(&reserved).unwrap_err(), rustix::io::Errno::INVAL);
}

#[test]
fn an_occupied_port_disables_only_a_default() {
    let bind =
        |address| listener::bind("Flight SQL", "--flight-port", &address, Presence::Required);
    let first = bind("127.0.0.1:0".parse().unwrap()).unwrap().unwrap();
    let address = first.local_addr().unwrap();
    let log = crate::cli::logging::tests::capture(|| {
        assert!(listener::available(bind(address), None).unwrap().is_none());
        let error = listener::available(bind(address), Some(address.port())).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    });
    assert_eq!(log.lines().count(), 1, "{log}");
    assert!(log.contains("--flight-port") && log.contains(&address.to_string()), "{log}");
}

#[test]
fn descriptor_exhaustion_is_distinguished_from_other_accept_errors() {
    for errno in [rustix::io::Errno::MFILE, rustix::io::Errno::NFILE] {
        let error = io::Error::from_raw_os_error(errno.raw_os_error());
        assert!(listener::is_descriptor_exhaustion(&error));
    }
    let other = io::Error::from_raw_os_error(rustix::io::Errno::NOMEM.raw_os_error());
    assert!(!listener::is_descriptor_exhaustion(&other));
}

fn bind_test_listener() -> (core::net::SocketAddr, TcpListener) {
    let std_listener =
        listener::bind("test", "--test-port", &"127.0.0.1:0".parse().unwrap(), Presence::Required)
            .unwrap()
            .unwrap();
    let address = std_listener.local_addr().unwrap();
    (address, TcpListener::from_std(std_listener).unwrap())
}

async fn connect_pair(
    address: core::net::SocketAddr,
    listener: &TcpListener,
    send: SendCap,
) -> (TcpStream, TcpStream) {
    let (client, (server, _)) =
        tokio::join!(TcpStream::connect(address), listener::accept_with(listener, send));
    (client.unwrap(), server)
}

#[tokio::test]
async fn accept_with_applies_linger_recv_and_send_caps() {
    let (address, listener) = bind_test_listener();

    // SendCap::Buffer pins SO_SNDBUF, SO_RCVBUF, SO_LINGER{1,0}, and TCP_NODELAY.
    let (_client_buf, server_buf) =
        connect_pair(address, &listener, SendCap::Buffer(listener::SOCKET_BUFFER_BYTES)).await;
    assert!(server_buf.nodelay().unwrap());
    assert_eq!(rustix::net::sockopt::socket_linger(&server_buf).unwrap(), Some(Duration::ZERO));
    let rcvbuf = rustix::net::sockopt::socket_recv_buffer_size(&server_buf).unwrap();
    assert!(
        (listener::SOCKET_BUFFER_BYTES..=2 * listener::SOCKET_BUFFER_BYTES).contains(&rcvbuf),
        "SO_RCVBUF={rcvbuf} outside expected bounded range"
    );
    let sndbuf = rustix::net::sockopt::socket_send_buffer_size(&server_buf).unwrap();
    assert!(
        (listener::SOCKET_BUFFER_BYTES..=2 * listener::SOCKET_BUFFER_BYTES).contains(&sndbuf),
        "SO_SNDBUF={sndbuf} outside expected bounded range"
    );

    // unlock_recv_buffer raises SO_RCVBUF and pin_recv_buffer restores it.
    listener::unlock_recv_buffer(&server_buf).unwrap();
    let unlocked = rustix::net::sockopt::socket_recv_buffer_size(&server_buf).unwrap();
    assert!(unlocked > rcvbuf, "unlocked SO_RCVBUF={unlocked} must exceed pinned {rcvbuf}");
    listener::pin_recv_buffer(&server_buf).unwrap();
    let repinned = rustix::net::sockopt::socket_recv_buffer_size(&server_buf).unwrap();
    assert!(
        (listener::SOCKET_BUFFER_BYTES..=2 * listener::SOCKET_BUFFER_BYTES).contains(&repinned),
        "repinned SO_RCVBUF={repinned} outside expected bounded range"
    );

    // SendCap::Lowat sets TCP_NOTSENT_LOWAT on Linux without pinning SO_SNDBUF.
    let (_client_lowat, server_lowat) =
        connect_pair(address, &listener, SendCap::Lowat(listener::SOCKET_BUFFER_BYTES)).await;
    assert!(server_lowat.nodelay().unwrap());
    assert_eq!(rustix::net::sockopt::socket_linger(&server_lowat).unwrap(), Some(Duration::ZERO));
    #[cfg(target_os = "linux")]
    {
        let lowat = socket2::SockRef::from(&server_lowat).tcp_notsent_lowat().unwrap();
        assert_eq!(lowat, u32::try_from(listener::SOCKET_BUFFER_BYTES).unwrap());
    }
}

#[tokio::test]
async fn clean_close_holds_permit_until_eof_and_drop_resets_immediately() {
    let (address, listener) = bind_test_listener();
    let sockets = Arc::new(Sockets::new(2, crate::sockets::FIRST_REQUEST));
    assert_eq!(sockets.limit(), 2);

    // Clean close delivers payload + FIN and holds the Sockets permit until peer closes.
    let (mut client, mut server) =
        connect_pair(address, &listener, SendCap::Buffer(listener::SOCKET_BUFFER_BYTES)).await;
    let permit = sockets.admit().unwrap();
    assert_eq!(sockets.available(), 1);
    server.write_all(b"hello").await.unwrap();
    let sockets_check = Arc::clone(&sockets);
    let closing = tokio::spawn(async move {
        let _permit_guard = permit;
        listener::clean_close(&mut server, Duration::from_secs(2)).await;
    });
    let mut received = [0_u8; 5];
    let _ = client.read_exact(&mut received).await.unwrap();
    assert_eq!(&received, b"hello");
    let mut eof = [0_u8; 1];
    assert_eq!(client.read(&mut eof).await.unwrap(), 0);
    // Permit stays held while peer keeps its write side open.
    assert_eq!(sockets_check.available(), 1);
    drop(client);
    tokio::time::timeout(Duration::from_secs(2), closing).await.unwrap().unwrap();
    assert_eq!(sockets.available(), 2);

    // Dropping a configured socket without clean_close resets immediately (SO_LINGER{1,0}).
    let (mut client2, server2) =
        connect_pair(address, &listener, SendCap::Buffer(listener::SOCKET_BUFFER_BYTES)).await;
    drop(server2);
    let mut scratch = [0_u8; 16];
    let result =
        tokio::time::timeout(Duration::from_secs(2), client2.read(&mut scratch)).await.unwrap();
    #[cfg(target_os = "linux")]
    assert!(
        matches!(result, Err(ref error) if error.kind() == io::ErrorKind::ConnectionReset),
        "expected ConnectionReset after SO_LINGER{{1,0}} drop on Linux, got {result:?}"
    );
    #[cfg(not(target_os = "linux"))]
    assert!(
        matches!(result, Err(ref error) if error.kind() == io::ErrorKind::ConnectionReset)
            || matches!(result, Ok(0)),
        "expected RST or immediate EOF after SO_LINGER{{1,0}} drop, got {result:?}"
    );
}

/// Reply size exceeding `SO_SNDBUF` to exercise clean-close draining after early peer half-close.
#[cfg(target_os = "linux")]
const HALF_CLOSE_REPLY_BYTES: usize = 256 << 10;

#[cfg(target_os = "linux")]
#[tokio::test]
async fn clean_close_delivers_reply_when_peer_half_closed_early() {
    let (address, listener) = bind_test_listener();
    let (mut client, mut server) =
        connect_pair(address, &listener, SendCap::Buffer(listener::SOCKET_BUFFER_BYTES)).await;
    // Peer half-closes its write side BEFORE reading our reply.
    tokio::io::AsyncWriteExt::shutdown(&mut client).await.unwrap();

    let payload = vec![0x5A_u8; HALF_CLOSE_REPLY_BYTES];
    let expected = payload.clone();
    let server_task = tokio::spawn(async move {
        server.write_all(&payload).await.unwrap();
        listener::clean_close(&mut server, Duration::from_secs(2)).await;
    });

    // Brief pause so server reaches `clean_close` while reply bytes remain in the kernel queue.
    tokio::time::sleep(Duration::from_millis(20)).await;
    let mut received = Vec::with_capacity(HALF_CLOSE_REPLY_BYTES);
    let _ = tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received.len(), expected.len());
    assert_eq!(received, expected);
    tokio::time::timeout(Duration::from_secs(2), server_task).await.unwrap().unwrap();
}
