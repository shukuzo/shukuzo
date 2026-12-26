//! The node's end of a worker's calls.

use core::pin::Pin;
use core::task::{Context, Poll};
use std::io::{self, IoSlice};
use std::os::unix::net::UnixStream;

use rustix::io::Errno;
use rustix::net::{self, RecvFlags, SendAncillaryBuffer, SendFlags};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};

/// A blocking socket that a task waits on as well. The task's own calls do not wait, so
/// `O_NONBLOCK` never reaches the threads that read and write beside it.
#[derive(Debug)]
pub struct DontWaitSocket(AsyncFd<UnixStream>);

impl DontWaitSocket {
    /// Registers `socket` with the current runtime.
    pub fn try_new(socket: UnixStream) -> io::Result<Self> {
        // SAFETY: `socket` is owned by `AsyncFd` and remains open and unchanged until drop.
        let registered = unsafe {
            AsyncFd::register_with_interest(socket, Interest::READABLE | Interest::WRITABLE)
        }?;
        Ok(Self(registered))
    }

    /// The blocking socket.
    pub fn blocking(&self) -> &UnixStream {
        self.0.get_ref()
    }

    /// Waits until the worker closes its end.
    pub async fn closed(&self) {
        // Bound: waits until the worker closes its end of the Unix socket.
        loop {
            let Ok(mut guard) = self.0.readable().await else { return };
            if guard.ready().is_read_closed() {
                return;
            }
            let mut probe = [0_u8; 1];
            match net::recv(self.blocking(), &mut probe, RecvFlags::PEEK | RecvFlags::DONTWAIT) {
                Ok((0, _)) => return,
                Ok(_) => {
                    // Unread worker bytes can only appear if the worker violated the send/ack
                    // protocol; parking avoids a busy-spin, and preemption still releases the full
                    // slot immediately in `Parent::report` via `release_all`.
                    core::future::pending::<()>().await;
                }
                Err(Errno::AGAIN | Errno::INTR) => {
                    guard.clear_ready();
                }
                Err(_) => return,
            }
        }
    }
}

/// What holds the node's end of a worker's calls.
pub trait CallSocket: Send + Sync + 'static {
    /// The socket for the call's store requests and replies.
    fn calls(&self) -> &DontWaitSocket;
}

impl CallSocket for DontWaitSocket {
    fn calls(&self) -> &DontWaitSocket {
        self
    }
}

impl AsyncRead for &DontWaitSocket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // Bound: retries only on EINTR or spurious readiness.
        loop {
            let mut guard = core::task::ready!(self.0.poll_read_ready(cx))?;
            match guard.try_io(|inner| {
                let (read, _) =
                    net::recv(inner.get_ref(), buf.initialize_unfilled(), RecvFlags::DONTWAIT)?;
                Ok(read)
            }) {
                Ok(Ok(read)) => {
                    buf.advance(read);
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_would_block) => {}
            }
        }
    }
}

impl AsyncWrite for &DontWaitSocket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        // Bound: retries only on EINTR or spurious readiness.
        loop {
            let mut guard = core::task::ready!(self.0.poll_write_ready(cx))?;
            match guard.try_io(|inner| {
                let mut control = SendAncillaryBuffer::default();
                Ok(net::sendmsg(inner.get_ref(), bufs, &mut control, SendFlags::DONTWAIT)?)
            }) {
                Ok(Ok(written)) => return Poll::Ready(Ok(written)),
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_would_block) => {}
            }
        }
    }

    fn is_write_vectored(&self) -> bool {
        true
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.0.get_ref().shutdown(std::net::Shutdown::Write))
    }
}
