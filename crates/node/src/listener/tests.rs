use core::task::Poll;
use core::time::Duration;
use std::io;

use futures::FutureExt as _;
use tokio::net::{TcpListener, TcpStream};

use crate::listener::{self, Presence};

/// Descriptor exhaustion and every other failure of the listener wait a second before the next
/// accept, so the listener neither spins nor ends.
#[tokio::test(start_paused = true)]
async fn listener_errors_wait_before_retrying() {
    for kind in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::Interrupted,
    ] {
        assert!(
            listener::retry(&kind.into()).now_or_never().is_some(),
            "a queued connection's {kind:?} waited before the next accept"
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
        assert!(listener::retry(&error).now_or_never().is_some());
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
        let waiting = listener::retry(&error);
        tokio::pin!(waiting);
        assert!(
            futures::poll!(waiting.as_mut()).is_pending(),
            "an accept error did not back off: {error}"
        );
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        tokio::time::advance(Duration::from_millis(500)).await;
        assert!(matches!(futures::poll!(waiting), Poll::Ready(())));
    }
}

#[tokio::test]
async fn reserved_socket_refuses_connections_until_listen() {
    let socket =
        listener::bind("test", "--port", &"127.0.0.1:0".parse().unwrap(), Presence::Required)
            .unwrap()
            .unwrap();
    let address = socket.local_addr().unwrap();
    let refused = TcpStream::connect(address).await.unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);

    let listener = TcpListener::from_std(listener::listen(socket, "test").unwrap()).unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (accepted, peer) = listener::accept(&listener).await;
    assert_eq!(peer, client.local_addr().unwrap());
    assert_eq!(accepted.local_addr().unwrap(), address);
}

/// Linux allows two `SO_REUSEADDR` binds until the first listener starts.
#[cfg(target_os = "linux")]
#[test]
fn an_occupied_port_at_listen_disables_only_a_default() {
    let bind = |address| {
        listener::bind("Flight SQL", "--flight-port", &address, Presence::Required)
            .unwrap()
            .unwrap()
    };
    let first = bind("127.0.0.1:0".parse().unwrap());
    let address = first.local_addr().unwrap();
    let default = bind(address);
    let requested = bind(address);
    let listen = |socket| listener::listen(socket, "Flight SQL (--flight-port)");
    let _listening = listen(first).unwrap();
    let log = crate::cli::logging::tests::capture(|| {
        assert!(listener::available(listen(default), None).unwrap().is_none());
        let error = listener::available(listen(requested), Some(address.port())).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    });
    assert_eq!(log.lines().count(), 1, "{log}");
    assert!(log.contains("--flight-port") && log.contains(&address.to_string()), "{log}");
}
