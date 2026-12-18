use core::task::Poll;
use core::time::Duration;
use std::io;

use futures::FutureExt as _;
use tokio::net::TcpStream;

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
async fn a_reserved_p2p_socket_refuses_connections() {
    let socket = listener::p2p("--port", &"127.0.0.1:0".parse().unwrap(), Presence::Required)
        .unwrap()
        .unwrap();
    let address =
        core::net::SocketAddr::try_from(rustix::net::getsockname(&socket.0).unwrap()).unwrap();
    let refused = TcpStream::connect(address).await.unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);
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
