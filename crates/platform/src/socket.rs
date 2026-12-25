//! Sockets that carry descriptors.

use std::io::{self, Error, ErrorKind, IoSlice, IoSliceMut};
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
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
    let rights = SendAncillaryMessage::ScmRights(rights);
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = vec![core::mem::MaybeUninit::uninit(); rights.size()];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(rights), "space for the rights");
    let sent = rustix::io::retry_on_intr(|| {
        net::sendmsg(&socket, &[IoSlice::new(bytes)], &mut control, SendFlags::empty())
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
