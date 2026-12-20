//! Each command is a 32-bit value. Two descriptors request a load or fork and none a kill.

use core::mem;
use std::io::{self, Error, ErrorKind, IoSlice};
use std::os::fd::{AsFd, BorrowedFd};
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;

use rustix::net::{self, SendAncillaryBuffer, SendAncillaryMessage, SendFlags};

const SPACE: usize = rustix::cmsg_space!(ScmRights(2));

pub(crate) fn send<F: AsFd>(pipe: &F, value: u32, rights: &[BorrowedFd<'_>]) -> io::Result<()> {
    #[expect(
        clippy::disallowed_types,
        reason = "rustix takes ancillary storage as MaybeUninit bytes"
    )]
    let mut space = [mem::MaybeUninit::uninit(); SPACE];
    let mut control = SendAncillaryBuffer::new(&mut space);
    assert!(control.push(SendAncillaryMessage::ScmRights(rights)), "space for both descriptors");
    let header = value.to_le_bytes();
    let sent = net::sendmsg(pipe, &[IoSlice::new(&header)], &mut control, SendFlags::empty())?;
    if sent != header.len() {
        return Err(Error::from(ErrorKind::WriteZero));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
pub(crate) enum Command {
    Pair { calls: UnixStream, grants: UnixStream },
    Kill,
}

#[cfg(target_os = "linux")]
pub(crate) fn receive(pipe: &UnixStream) -> io::Result<(u32, Command)> {
    #[expect(
        clippy::disallowed_types,
        reason = "rustix takes ancillary storage as MaybeUninit bytes"
    )]
    let mut space = [mem::MaybeUninit::uninit(); SPACE];
    let mut control = net::RecvAncillaryBuffer::new(&mut space);
    let mut header = [0_u8; size_of::<u32>()];
    let message = net::recvmsg(
        pipe,
        &mut [io::IoSliceMut::new(&mut header)],
        &mut control,
        net::RecvFlags::empty(),
    )?;
    if message.flags.contains(net::ReturnFlags::CTRUNC) {
        return Err(Error::other("truncated worker descriptors"));
    }
    if message.bytes == 0 {
        return Err(Error::from(ErrorKind::UnexpectedEof));
    }
    if message.bytes != header.len() {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    let command = match control.drain().next() {
        Some(net::RecvAncillaryMessage::ScmRights(mut rights)) => {
            let calls = UnixStream::from(rights.next().ok_or(ErrorKind::InvalidData)?);
            let grants = UnixStream::from(rights.next().ok_or(ErrorKind::InvalidData)?);
            Command::Pair { calls, grants }
        }
        _ => Command::Kill,
    };
    Ok((u32::from_le_bytes(header), command))
}
