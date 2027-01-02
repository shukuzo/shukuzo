//! Sockets that carry descriptors, and what TCP keeps of a connection.

#[cfg(target_os = "macos")]
use core::ops::RangeInclusive;
use std::io::{self, Error, ErrorKind, IoSlice, IoSliceMut};
use std::os::fd::{AsFd, AsRawFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;

use rustix::io::{Errno, FdFlags};
#[cfg(target_os = "macos")]
use rustix::net::sockopt;
use rustix::net::{
    self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, RecvMsg, ReturnFlags,
    SendAncillaryBuffer, SendAncillaryMessage, SendFlags,
};

/// Most descriptors one message carries.
pub const RIGHTS: usize = 8;

/// What Linux buffers by default. Rows cost 3.6 times the CPU with the 8,192 bytes of macOS.
#[cfg(target_os = "macos")]
const BUFFER_BYTES: usize = 212_992;

/// The option of `asm-generic/socket.h` that says which buffers keep a size set by hand.
#[cfg(target_os = "linux")]
pub(crate) const SO_BUF_LOCK: i32 = 72;

/// The bit of `SO_BUF_LOCK` (`include/net/sock.h`) that keeps the send buffer at its set size.
#[cfg(target_os = "linux")]
const SOCK_SNDBUF_LOCK: u32 = 1;

/// The option that [`limit_unsent`] sets.
#[cfg(target_os = "linux")]
pub(crate) const TCP_NOTSENT_LOWAT: i32 = libc::TCP_NOTSENT_LOWAT;

/// The option that [`limit_unsent`] sets, from `netinet/tcp.h`.
#[cfg(target_os = "macos")]
pub(crate) const TCP_NOTSENT_LOWAT: i32 = 0x201;

/// The states of `netinet/tcp_fsm.h` in which a socket that sent its end waits for the peer's word
/// that it came: `FIN_WAIT_1`, `CLOSING` and `LAST_ACK`.
#[cfg(target_os = "macos")]
const UNACKNOWLEDGED: RangeInclusive<u8> = 6..=8;

/// A pair of connected sockets that hold a few frames each way.
pub fn pair() -> io::Result<(UnixStream, UnixStream)> {
    cfg_select! {
        target_os = "linux" => UnixStream::pair(),
        target_os = "macos" => {
            let (first, second) = UnixStream::pair()?;
            for socket in [&first, &second] {
                sockopt::set_socket_send_buffer_size(socket, BUFFER_BYTES)?;
                sockopt::set_socket_recv_buffer_size(socket, BUFFER_BYTES)?;
            }
            Ok((first, second))
        }
    }
}

/// Sends `bytes` with `rights` as one message.
///
/// The sender keeps its own copy of a socket until the peer's next word: macOS empties a socket in
/// flight that no process holds.
pub fn send<S: AsFd>(socket: S, bytes: &[u8], rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    send_with(socket.as_fd(), bytes, rights, SendFlags::empty())
}

/// Sends as [`send`] does, but fails with `WouldBlock` where that waits.
pub fn try_send<S: AsFd>(socket: S, bytes: &[u8], rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    send_with(socket.as_fd(), bytes, rights, SendFlags::DONTWAIT)
}

fn send_with(
    socket: BorrowedFd<'_>,
    bytes: &[u8],
    rights: &[BorrowedFd<'_>],
    flags: SendFlags,
) -> io::Result<()> {
    let rights = SendAncillaryMessage::ScmRights(rights);
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = vec![core::mem::MaybeUninit::uninit(); rights.size()];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(rights), "space for the rights");
    let sent = rustix::io::retry_on_intr(|| {
        net::sendmsg(socket, &[IoSlice::new(bytes)], &mut control, flags)
    })?;
    if sent != bytes.len() {
        return Err(Error::from(ErrorKind::WriteZero));
    }
    Ok(())
}

/// Receives one message into `bytes`: how many came, and its descriptors, closed on exec.
///
/// Fails with `EMFILE` when the process can open no more descriptors. The message's bytes are read
/// then too, so the stream stays in step. Nothing is allocated: an idle worker receives its next
/// call under a limit that leaves it no memory.
pub fn receive<S: AsFd>(
    socket: S,
    bytes: &mut [u8],
) -> io::Result<(usize, [Option<OwnedFd>; RIGHTS])> {
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = [core::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(RIGHTS))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let message = receive_message(socket.as_fd(), &mut [IoSliceMut::new(bytes)], &mut control)?;
    let mut descriptors = [const { None }; RIGHTS];
    let mut free = descriptors.iter_mut();
    for ancillary in control.drain() {
        if let RecvAncillaryMessage::ScmRights(rights) = ancillary {
            // reason: `space` takes no more descriptors than there are places.
            for (descriptor, place) in rights.zip(free.by_ref()) {
                *place = Some(descriptor);
            }
        }
    }
    if message.flags.contains(ReturnFlags::CTRUNC) {
        return Err(Error::from(Errno::MFILE));
    }
    if cfg!(target_os = "macos") {
        for descriptor in descriptors.iter().flatten() {
            rustix::io::fcntl_setfd(descriptor, FdFlags::CLOEXEC)?;
        }
    }
    Ok((message.bytes, descriptors))
}

fn receive_message(
    socket: BorrowedFd<'_>,
    bytes: &mut [IoSliceMut<'_>],
    control: &mut RecvAncillaryBuffer<'_>,
) -> rustix::io::Result<RecvMsg> {
    cfg_select! {
        target_os = "linux" => rustix::io::retry_on_intr(|| {
            net::recvmsg(socket, bytes, control, RecvFlags::CMSG_CLOEXEC)
        }),
        target_os = "macos" => {
            let received = rustix::io::retry_on_intr(|| {
                net::recvmsg(socket, bytes, control, RecvFlags::empty())
            });
            if received.as_ref().is_err_and(|error| *error == Errno::MFILE) {
                // The kernel dropped the descriptors and left the bytes.
                let _ = rustix::io::retry_on_intr(|| rustix::io::readv(socket, bytes))?;
            }
            received
        }
    }
}

/// Lets a TCP socket take no more once about `bytes` wait in it to be sent. What is under way to
/// the peer does not count.
pub fn limit_unsent<S: AsFd>(socket: S, bytes: u32) -> io::Result<()> {
    set(socket.as_fd(), libc::IPPROTO_TCP, TCP_NOTSENT_LOWAT, bytes)
}

/// Gives the size of a socket's send buffer back to the kernel after it was set by hand,
/// leaving any pinned receive buffer in place. Linux does so from 5.15, macOS never.
pub fn free_send_buffer<S: AsFd>(socket: S) -> io::Result<()> {
    cfg_select! {
        target_os = "linux" => {
            let mask = get(socket.as_fd(), libc::SOL_SOCKET, SO_BUF_LOCK)?;
            set(socket.as_fd(), libc::SOL_SOCKET, SO_BUF_LOCK, mask & !SOCK_SNDBUF_LOCK)
        }
        target_os = "macos" => {
            let _ = socket;
            Err(Error::from(ErrorKind::Unsupported))
        }
    }
}

#[cfg(any(target_os = "linux", feature = "testing"))]
pub(crate) fn get(socket: BorrowedFd<'_>, level: i32, option: i32) -> io::Result<u32> {
    let mut value: u32 = 0;
    let mut size = libc::socklen_t::try_from(size_of::<u32>()).map_err(Error::other)?;
    // SAFETY: the kernel writes one number of `size` bytes, which `value` holds.
    let status = unsafe {
        libc::getsockopt(socket.as_raw_fd(), level, option, (&raw mut value).cast(), &raw mut size)
    };
    if status == 0_i32 { Ok(value) } else { Err(Error::last_os_error()) }
}

fn set(socket: BorrowedFd<'_>, level: i32, option: i32, value: u32) -> io::Result<()> {
    let size = libc::socklen_t::try_from(size_of::<u32>()).map_err(Error::other)?;
    // SAFETY: the option is a number of `size` bytes, which `value` holds.
    let status = unsafe {
        libc::setsockopt(socket.as_raw_fd(), level, option, (&raw const value).cast(), size)
    };
    if status == 0_i32 { Ok(()) } else { Err(Error::last_os_error()) }
}

/// Bytes a TCP socket keeps until its peer acknowledges them.
pub fn unacknowledged_bytes<S: AsFd>(socket: S) -> io::Result<usize> {
    cfg_select! {
        target_os = "linux" => {
            let mut bytes: libc::c_int = 0;
            // SAFETY: the kernel writes one number, which `bytes` holds.
            let status =
                unsafe { libc::ioctl(socket.as_fd().as_raw_fd(), libc::TIOCOUTQ, &raw mut bytes) };
            if status != 0_i32 {
                return Err(Error::last_os_error());
            }
            usize::try_from(bytes).map_err(Error::other)
        }
        target_os = "macos" => {
            let mut bytes: libc::c_int = 0;
            let mut size =
                libc::socklen_t::try_from(size_of_val(&bytes)).map_err(Error::other)?;
            // SAFETY: the kernel writes one number of `size` bytes, which `bytes` holds.
            let status = unsafe {
                libc::getsockopt(
                    socket.as_fd().as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_NWRITE,
                    (&raw mut bytes).cast(),
                    &raw mut size,
                )
            };
            if status != 0_i32 {
                return Err(Error::last_os_error());
            }
            usize::try_from(bytes).map_err(Error::other)
        }
    }
}

/// Whether the peer of a TCP socket that both sides closed for writing still has to acknowledge
/// the last of it. On Linux only then does the socket still have a peer.
pub fn unacknowledged<S: AsFd>(socket: S) -> bool {
    cfg_select! {
        target_os = "linux" => net::getpeername(socket).is_ok(),
        target_os = "macos" => {
            let mut info = libc::tcp_connection_info::default();
            let Ok(mut size) = libc::socklen_t::try_from(size_of_val(&info)) else { return false };
            // SAFETY: the kernel writes at most `size` bytes, the size of `info`.
            let status = unsafe {
                libc::getsockopt(
                    socket.as_fd().as_raw_fd(),
                    libc::IPPROTO_TCP,
                    libc::TCP_CONNECTION_INFO,
                    (&raw mut info).cast(),
                    &raw mut size,
                )
            };
            status == 0_i32 && UNACKNOWLEDGED.contains(&info.tcpi_state)
        }
    }
}

/// Whether `error`, from accepting a connection, is the network's word about one that waited. Only
/// Linux gives that to the listener.
pub fn is_network_failure(error: &Error) -> bool {
    cfg_select! {
        target_os = "linux" => matches!(
            Errno::from_io_error(error),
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
        ),
        target_os = "macos" => {
            let _ = error;
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read as _, Write as _};
    use std::os::fd::AsFd as _;

    use rustix::io::{Errno, FdFlags};
    use rustix::process::{self, Resource, Rlimit};

    use crate::socket;

    #[test]
    fn lost_descriptors_are_an_error_and_the_stream_stays_in_step() {
        let (mut sender, mut receiver) = socket::pair().unwrap();
        let mut byte = [0];
        let descriptor = sender.try_clone().unwrap();

        socket::send(&sender, &[1], &[descriptor.as_fd()]).unwrap();
        let (count, received) = socket::receive(&receiver, &mut byte).unwrap();
        assert_eq!((count, byte), (1, [1]));
        let [Some(received), None, ..] = received else { panic!("one descriptor was sent") };
        assert!(rustix::io::fcntl_getfd(&received).unwrap().contains(FdFlags::CLOEXEC));

        socket::send(&sender, &[2], &[descriptor.as_fd(); 3 * socket::RIGHTS]).unwrap();
        let refused = socket::receive(&receiver, &mut byte).unwrap_err();
        assert_eq!(Errno::from_io_error(&refused), Some(Errno::MFILE));

        socket::send(&sender, &[3], &[descriptor.as_fd()]).unwrap();
        let limit = process::getrlimit(Resource::Nofile);
        process::setrlimit(Resource::Nofile, Rlimit { current: Some(0), ..limit }).unwrap();
        let refused = socket::receive(&receiver, &mut byte).unwrap_err();
        process::setrlimit(Resource::Nofile, limit).unwrap();
        assert_eq!(Errno::from_io_error(&refused), Some(Errno::MFILE));

        sender.write_all(&[4]).unwrap();
        receiver.read_exact(&mut byte).unwrap();
        assert_eq!(byte, [4]);
    }
}
