//! A length-delimited request followed by one SCALE answer in bounded frames.

use std::io::{self, Read as _, Write as _};
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, Output};
use rustix::net::{
    self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags,
};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::scale;

use crate::boundary::{self, Failure};

const SPACE: usize = rustix::cmsg_space!(ScmRights(1));

const PREFIX: usize = size_of::<u32>();
const LAST: u32 = 1 << 31;
const ERROR: u32 = 1 << 30;

fn length(socket: &mut &UnixStream) -> Result<Option<u32>, Failure> {
    let mut prefix = [0; PREFIX];
    // Bound: retry only a read interrupted before it returned any bytes.
    let read = loop {
        match socket.read(&mut prefix) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => break result?,
        }
    };
    if read == 0 {
        return Ok(None);
    }
    socket.read_exact(prefix.get_mut(read..).expect("the read fits the prefix"))?;
    Ok(Some(u32::from_le_bytes(prefix)))
}

pub(crate) fn request<T: Decode>(
    mut socket: &UnixStream,
    charge: &mut Charge,
) -> Result<Option<T>, Failure> {
    let Some(size) = length(&mut socket)? else { return Ok(None) };
    let len = usize::try_from(size).expect("the length fits usize");
    if len > boundary::MAX_REQUEST_BYTES - PREFIX {
        return Err(Failure::Oversized);
    }
    let mut frame = charge.split(0);
    let mut bytes = Vec::new();
    frame.reserve(&mut bytes, len)?;
    bytes.resize(len, 0);
    socket.read_exact(&mut bytes)?;
    scale::decode_all_with(
        &bytes,
        |amount| charge.grow(amount).map_err(Failure::from),
        |_error| Failure::Malformed,
    )
    .map(Some)
}

/// The worker owns the accumulation of a reply, including values spanning many frames.
#[derive(Debug)]
pub(crate) struct Wire {
    socket: UnixStream,
    bytes: Vec<u8>,
}

impl Wire {
    pub(crate) const fn new(socket: UnixStream) -> Self {
        Self { socket, bytes: Vec::new() }
    }

    pub(crate) fn open(
        &mut self,
        request: boundary::StateOpen,
    ) -> Result<boundary::Opened, Failure> {
        let have = request.have;
        let mut opened: boundary::Opened = self.call(&boundary::Request::StateOpen(request))?;
        if have == Some(opened.hash) {
            return Ok(opened);
        }
        #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
        let mut space = [core::mem::MaybeUninit::uninit(); SPACE];
        let mut control = RecvAncillaryBuffer::new(&mut space);
        let mut marker = [0];
        let message = net::recvmsg(
            &self.socket,
            &mut [io::IoSliceMut::new(&mut marker)],
            &mut control,
            RecvFlags::empty(),
        )?;
        if message.bytes == 0 {
            return Err(Failure::Closed);
        }
        if message.flags.contains(ReturnFlags::CTRUNC) {
            return Err(Failure::Malformed);
        }
        let Some(RecvAncillaryMessage::ScmRights(mut rights)) = control.drain().next() else {
            return Err(Failure::Malformed);
        };
        opened.form = Some(std::fs::File::from(rights.next().ok_or(Failure::Malformed)?));
        if rights.next().is_some() {
            return Err(Failure::Malformed);
        }
        Ok(opened)
    }

    pub(crate) fn answer<T: Decode>(&mut self) -> Result<T, Failure> {
        self.bytes.clear();
        let mut failed = false;
        // Bound: each pass consumes one frame until the final frame or EOF.
        loop {
            let prefix = length(&mut &self.socket)?.ok_or(Failure::Closed)?;
            if prefix & ERROR != 0 {
                // A failure in a later store pass supersedes any earlier partial result.
                self.bytes.clear();
                failed = true;
            }
            let count = usize::try_from(prefix & !(LAST | ERROR)).expect("the length fits usize");
            if count > boundary::FRAME_BYTES - PREFIX {
                return Err(Failure::Malformed);
            }
            let start = self.bytes.len();
            self.bytes.resize(start + count, 0);
            self.socket
                .read_exact(self.bytes.get_mut(start..).expect("the frame was just appended"))?;
            if prefix & LAST != 0 {
                break;
            }
        }
        if failed {
            return Err(scale::decode_all(&self.bytes).map_err(|_error| Failure::Malformed)?);
        }
        // Stored named enums nest a box, arms and fields under the reply envelope.
        scale::decode_all_with_depth(
            &self.bytes,
            3 * u32::from(scale::MAX_DEPTH) + 8,
            |_| Ok(()),
            |_error| Failure::Malformed,
        )
    }

    pub(crate) fn call<T: Decode, R: Encode>(&mut self, request: &R) -> Result<T, Failure> {
        self.bytes.clear();
        self.bytes.resize(PREFIX, 0);
        request.encode_to(&mut self.bytes);
        let Ok(size) = u32::try_from(self.bytes.len() - PREFIX) else {
            self.socket.shutdown(std::net::Shutdown::Both)?;
            return Err(Failure::Oversized);
        };
        *self.bytes.first_chunk_mut().expect("the request starts with its length") =
            size.to_le_bytes();
        self.socket.write_all(&self.bytes)?;
        crate::probe::count(crate::probe::Site::Request { socket: &self.socket }, 1);
        self.answer()
    }
}

/// SCALE's Output is infallible. Keep the first write error through the end of the value.
pub(crate) struct Frames<S> {
    pass: Arc<boundary::state::Pass>,
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    bytes: Vec<u8>,
    flags: u32,
    error: Option<io::Error>,
}

impl<S> Frames<S> {
    pub(crate) fn new(socket: Arc<S>, stream: fn(&S) -> &UnixStream) -> Self {
        let mut bytes = Vec::with_capacity(boundary::FRAME_BYTES);
        bytes.resize(PREFIX, 0);
        Self { pass: Arc::default(), socket, stream, bytes, flags: 0, error: None }
    }

    pub(crate) fn begin(&self, gate: &boundary::ReadGate) {
        self.pass.begin(gate);
    }

    pub(crate) fn pass(&self) -> Arc<boundary::state::Pass> {
        Arc::clone(&self.pass)
    }

    pub(crate) fn budget<F: Fn() -> bool + Send + Sync + 'static>(
        &self,
        budget: Budget,
        active: F,
    ) -> Budget {
        let pass = Arc::clone(&self.pass);
        budget.while_active(move || {
            pass.give_turn();
            active()
        })
    }

    pub(crate) fn open(
        &mut self,
        result: &Result<boundary::Opened, Failure>,
    ) -> Result<(), Failure> {
        self.reply(result)?;
        if let Ok(opened) = result
            && let Some(file) = &opened.form
        {
            #[expect(
                clippy::disallowed_types,
                reason = "rustix takes uninitialized ancillary storage"
            )]
            let mut space = [core::mem::MaybeUninit::uninit(); SPACE];
            let rights = [file.as_fd()];
            let mut control = SendAncillaryBuffer::new(&mut space);
            assert!(control.push(SendAncillaryMessage::ScmRights(&rights)), "space for one form");
            let socket = (self.stream)(&self.socket);
            if net::sendmsg(socket, &[io::IoSlice::new(&[0])], &mut control, SendFlags::empty())?
                != 1
            {
                return Err(Failure::Closed);
            }
        }
        Ok(())
    }

    pub(crate) fn reply<T: Encode>(&mut self, result: &Result<T, Failure>) -> Result<(), Failure> {
        self.pass.end();
        match result {
            Ok(value) => value.encode_to(self),
            Err(Failure::Closed) => return Err(Failure::Closed),
            Err(Failure::InvalidHandle) => return Err(Failure::InvalidHandle),
            Err(error) => {
                self.bytes.truncate(PREFIX);
                self.flags = ERROR;
                error.encode_to(self);
            }
        }
        self.flags |= LAST;
        self.flush(&[]);
        match self.error.take() {
            Some(error) => Err(Failure::from(error)),
            None if matches!(result, Err(Failure::Limit)) => Err(Failure::Limit),
            None => Ok(()),
        }
    }

    fn flush(&mut self, tail: &[u8]) {
        if self.error.is_none() {
            let count = u32::try_from(self.bytes.len() - PREFIX + tail.len())
                .expect("the frame length fits u32");
            *self.bytes.first_chunk_mut().expect("the frame starts with its length") =
                (self.flags | count).to_le_bytes();
            self.error = self
                .pass
                .outside(|| {
                    let mut socket = (self.stream)(&self.socket);
                    socket.write_all(&self.bytes).and_then(|()| socket.write_all(tail))
                })
                .err();
        }
        self.flags = 0;
        self.bytes.truncate(PREFIX);
    }
}

impl<S> Output for Frames<S> {
    fn write(&mut self, mut bytes: &[u8]) {
        // Full frames borrow their payload directly from the store or runtime memory.
        // Bound: each pass fills a frame or takes the remaining bytes.
        while !bytes.is_empty() && self.error.is_none() {
            let available = boundary::FRAME_BYTES - self.bytes.len();
            if bytes.len() < available {
                self.bytes.extend_from_slice(bytes);
                break;
            }
            let (part, rest) = bytes.split_at_checked(available).expect("one full frame remains");
            self.flush(part);
            bytes = rest;
        }
    }
}
