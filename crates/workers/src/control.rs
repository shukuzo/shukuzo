//! Each command is a 32-bit value. A load and a fork carry two descriptors and a kill none.

use std::io::{self, Error, ErrorKind};
use std::os::unix::net::UnixStream;

pub(crate) enum Command {
    Pair { calls: UnixStream, grants: UnixStream },
    Kill,
}

pub(crate) fn receive(pipe: &UnixStream) -> io::Result<(u32, Command)> {
    let mut header = [0; size_of::<u32>()];
    let (count, descriptors) = shukuzo_platform::socket::receive(pipe, &mut header)?;
    if count == 0 {
        return Err(Error::from(ErrorKind::UnexpectedEof));
    }
    if count != header.len() {
        return Err(Error::from(ErrorKind::InvalidData));
    }
    let mut sockets = descriptors.into_iter().flatten().map(UnixStream::from);
    let command = match (sockets.next(), sockets.next()) {
        (Some(calls), Some(grants)) => Command::Pair { calls, grants },
        (Some(_), None) => return Err(Error::from(ErrorKind::InvalidData)),
        (None, _) => Command::Kill,
    };
    Ok((u32::from_le_bytes(header), command))
}
