//! Each command is a 32-bit value. A load carries two descriptors, a fork one and a kill none.

use std::io::{self, Error, ErrorKind};
use std::os::fd::{AsFd as _, BorrowedFd};
use std::os::unix::net::UnixStream;

pub(crate) enum Command {
    Pair { calls: UnixStream, grants: UnixStream },
    Single(UnixStream),
    Kill,
}

fn receive_bytes<const N: usize>(socket: BorrowedFd<'_>) -> io::Result<([u8; N], Command)> {
    let mut header = [0; N];
    let (count, descriptors) = shukuzo_platform::socket::receive(socket, &mut header)?;
    if count == 0 {
        return Err(Error::from(ErrorKind::UnexpectedEof));
    }
    if count != N {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    let mut sockets = descriptors.into_iter().flatten().map(UnixStream::from);
    let command = match (sockets.next(), sockets.next()) {
        (Some(calls), Some(grants)) => Command::Pair { calls, grants },
        (Some(calls), None) => Command::Single(calls),
        (None, _) => Command::Kill,
    };
    Ok((header, command))
}

pub(crate) fn receive_fd(socket: BorrowedFd<'_>) -> io::Result<Option<UnixStream>> {
    match receive_bytes(socket) {
        Ok(([1], Command::Single(calls))) => Ok(Some(calls)),
        Ok(([0], Command::Kill)) => Ok(None),
        Ok(_) => Err(Error::from(ErrorKind::InvalidData)),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(None),
        Err(error) => Err(error),
    }
}

pub(crate) fn receive(pipe: &UnixStream) -> io::Result<(u32, Command)> {
    let (header, command) = receive_bytes(pipe.as_fd())?;
    Ok((u32::from_le_bytes(header), command))
}
