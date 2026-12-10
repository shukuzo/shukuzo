use core::task::Poll;
use core::time::Duration;
use std::io;

use futures::FutureExt as _;
use tokio::net::{TcpListener, TcpStream};

use crate::listener::{Presence, accept, bind, listen, retry};

#[tokio::test]
async fn connection_errors_retry_without_waiting() {
    for kind in [
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::Interrupted,
    ] {
        assert!(
            retry(&kind.into()).now_or_never().is_some(),
            "a queued connection's {kind:?} waited before the next accept"
        );
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn pending_network_errors_retry_without_waiting() {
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
        assert!(retry(&error).now_or_never().is_some());
    }
}

/// Descriptor exhaustion and every other failure of the listener wait a second before the next
/// accept, so the listener neither spins nor ends.
#[tokio::test(start_paused = true)]
async fn listener_errors_wait_before_retrying() {
    let failures = [
        rustix::io::Errno::MFILE,
        rustix::io::Errno::NFILE,
        rustix::io::Errno::NOBUFS,
        rustix::io::Errno::NOMEM,
    ]
    .map(|error| io::Error::from_raw_os_error(error.raw_os_error()));
    let permission_denied = io::Error::new(io::ErrorKind::PermissionDenied, "listener");
    for error in failures.into_iter().chain([permission_denied]) {
        let waiting = retry(&error);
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
async fn descriptor_backoff_leaves_another_listener_free_to_accept() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
    let exhausted = io::Error::from_raw_os_error(rustix::io::Errno::MFILE.raw_os_error());
    tokio::time::pause();
    let waiting = retry(&exhausted);
    tokio::pin!(waiting);
    assert!(futures::poll!(waiting.as_mut()).is_pending());

    tokio::select! {
        biased;
        () = waiting.as_mut() => panic!("the second listener did not accept during backoff"),
        (socket, peer) = accept(&listener) => {
            assert_eq!(peer, client.local_addr().unwrap());
            assert_eq!(socket.local_addr().unwrap(), client.peer_addr().unwrap());
        }
    }
    assert!(futures::poll!(waiting.as_mut()).is_pending());
}

#[tokio::test]
async fn reserved_socket_refuses_connections_until_listen() {
    let socket = bind("test", "--port", &"127.0.0.1:0".parse().unwrap(), Presence::Required)
        .unwrap()
        .unwrap();
    let address = socket.local_addr().unwrap();
    let refused = TcpStream::connect(address).await.unwrap_err();
    assert_eq!(refused.kind(), io::ErrorKind::ConnectionRefused);

    let listener = TcpListener::from_std(listen(socket).unwrap()).unwrap();
    let client = TcpStream::connect(address).await.unwrap();
    let (accepted, peer) = accept(&listener).await;
    assert_eq!(peer, client.local_addr().unwrap());
    assert_eq!(accepted.local_addr().unwrap(), address);
}
