//! Each command is a 32-bit value. A load carries two descriptors, a fork one and a kill none.

use core::mem;
use std::io::{self, Error, ErrorKind, IoSlice};
use std::os::fd::{AsFd, BorrowedFd};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

use rustix::net::{self, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};

const SPACE: usize = rustix::cmsg_space!(ScmRights(2));

const fn send_flags() -> SendFlags {
    cfg_select! {
        target_os = "linux" => SendFlags::NOSIGNAL,
        _ => SendFlags::empty(),
    }
}

pub(crate) fn send_bytes<const N: usize, F: AsFd>(
    pipe: &F,
    payload: &[u8],
    rights: &[BorrowedFd<'_>],
) -> io::Result<()> {
    #[expect(
        clippy::disallowed_types,
        reason = "rustix takes ancillary storage as MaybeUninit bytes"
    )]
    let mut space = [mem::MaybeUninit::uninit(); N];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(SendAncillaryMessage::ScmRights(rights)), "space for worker descriptors");
    let sent = net::sendmsg(pipe, &[IoSlice::new(payload)], &mut control, send_flags())?;
    if sent != payload.len() {
        return Err(Error::from(ErrorKind::WriteZero));
    }
    Ok(())
}

pub(crate) fn send<F: AsFd>(pipe: &F, value: u32, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    send_bytes::<SPACE, _>(pipe, &value.to_le_bytes(), rights)
}

pub(crate) fn send_fd<F: AsFd>(pipe: &F, byte: u8, fd: BorrowedFd<'_>) -> io::Result<()> {
    send_bytes::<SPACE, _>(pipe, &[byte], &[fd])
}

#[cfg(target_os = "linux")]
fn recv_bytes<const N: usize>(socket: BorrowedFd<'_>) -> io::Result<([u8; N], Command)> {
    #[expect(
        clippy::disallowed_types,
        reason = "rustix takes ancillary storage as MaybeUninit bytes"
    )]
    let mut space = [mem::MaybeUninit::uninit(); SPACE];
    let mut control = net::RecvAncillaryBuffer::new(&mut space);
    let mut header = [0_u8; N];
    let message = rustix::io::retry_on_intr(|| {
        net::recvmsg(
            socket,
            &mut [io::IoSliceMut::new(&mut header)],
            &mut control,
            net::RecvFlags::CMSG_CLOEXEC,
        )
    })?;
    if message.flags.contains(net::ReturnFlags::CTRUNC) {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    if message.bytes == 0 {
        return Err(Error::from(ErrorKind::UnexpectedEof));
    }
    if message.bytes != N {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    let command = match control.drain().next() {
        Some(net::RecvAncillaryMessage::ScmRights(mut rights)) => {
            let first = UnixStream::from(rights.next().ok_or(ErrorKind::InvalidData)?);
            match rights.next() {
                Some(grants) => Command::Pair { calls: first, grants: UnixStream::from(grants) },
                None => Command::Single(first),
            }
        }
        _ => Command::Kill,
    };
    Ok((header, command))
}

#[cfg(target_os = "linux")]
pub(crate) fn receive_fd(socket: BorrowedFd<'_>) -> io::Result<Option<UnixStream>> {
    match recv_bytes(socket) {
        Ok(([1], Command::Single(calls))) => Ok(Some(calls)),
        Ok(([0], Command::Kill)) => Ok(None),
        Ok(_) => Err(Error::from(ErrorKind::InvalidData)),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}

#[cfg(target_os = "linux")]
pub(crate) enum Command {
    Pair { calls: UnixStream, grants: UnixStream },
    Single(UnixStream),
    Kill,
}

#[cfg(target_os = "linux")]
pub(crate) fn receive(pipe: &UnixStream) -> io::Result<(u32, Command)> {
    let (header, command) = recv_bytes(pipe.as_fd())?;
    Ok((u32::from_le_bytes(header), command))
}
