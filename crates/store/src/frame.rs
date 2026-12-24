//! Bounded streaming SCALE framing and `SCM_RIGHTS` descriptor transfer over Unix sockets.

use core::fmt;
use core::num::NonZeroUsize;
use std::io::{self, IoSlice, IoSliceMut, Read as _};
use std::os::fd::{AsFd as _, BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, Output};
use parking_lot::{Condvar, Mutex};
use rustix::io::Errno;
use rustix::net::{
    self, RecvAncillaryBuffer, RecvAncillaryMessage, RecvFlags, ReturnFlags, SendAncillaryBuffer,
    SendAncillaryMessage, SendFlags,
};
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::scale;
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, Interest};

/// Maximum wire frame size including its 4-byte length/flag prefix.
pub const FRAME_BYTES: usize = crate::import::PASS_BYTES;

/// Node and kernel memory allowance for one boundary call, independent of other calls.
pub const CALL_BYTES: usize = 32 << 20;

/// Size of the little-endian length/flag prefix on requests and reply frames.
pub const PREFIX_BYTES: usize = size_of::<u32>();

/// Maximum serialized payload bytes carried inside one wire frame chunk.
const MAX_FRAME_PAYLOAD: usize = FRAME_BYTES - PREFIX_BYTES;

const LAST: u32 = 1 << 31;
const ERROR: u32 = 1 << 30;
const LENGTH_MASK: u32 = !(LAST | ERROR);
const SPACE: usize = rustix::cmsg_space!(ScmRights(1));

/// Whether a reply frame carries normal reply bytes or an error payload superseding earlier frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyKind {
    /// Normal reply payload frame.
    Reply,
    /// Error payload frame carrying a serialized remote error.
    Error,
}

/// Whether a reply frame is followed by more chunks or terminates the reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FramePosition {
    /// Additional frames follow this chunk.
    More,
    /// Final frame of the reply.
    Last,
}

/// Encodes the 4-byte little-endian header for one reply frame chunk.
const fn encode_header(
    payload_len: usize,
    kind: ReplyKind,
    position: FramePosition,
) -> [u8; PREFIX_BYTES] {
    assert!(payload_len <= MAX_FRAME_PAYLOAD, "frame payload exceeds MAX_FRAME_PAYLOAD");
    let [b0, b1, b2, b3, ..] = payload_len.to_le_bytes();
    let mut header = u32::from_le_bytes([b0, b1, b2, b3]);
    if matches!(kind, ReplyKind::Error) {
        header |= ERROR;
    }
    if matches!(position, FramePosition::Last) {
        header |= LAST;
    }
    header.to_le_bytes()
}

/// SCALE-decodes one pre-read request payload, charging decoded allocations against `charge`.
pub fn decode_charged_request<T: Decode>(
    bytes: &[u8],
    charge: &mut Charge,
) -> Result<T, FrameError> {
    scale::decode_all_with(
        bytes,
        |amount| charge.grow(amount).map_err(FrameError::from_memory),
        |_error| FrameError::Malformed,
    )
}

/// Transport, framing, admission, or codec failure on a boundary socket.
#[derive(Debug)]
pub enum FrameError {
    /// The peer closed the socket before the exchange completed.
    Closed,
    /// The operating system reported a socket I/O error.
    Io(io::Error),
    /// Decoding or answering a call exceeded `CALL_BYTES`.
    Limit,
    /// A frame header, ancillary descriptor, or SCALE payload was malformed.
    Malformed,
    /// A request exceeded the configured request byte limit.
    Oversized,
}

impl FrameError {
    /// Classifies a socket I/O error into [`FrameError::Closed`] or [`FrameError::Io`].
    pub fn from_io(error: io::Error) -> Self {
        if matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::UnexpectedEof
        ) {
            return Self::Closed;
        }
        Self::Io(error)
    }

    fn from_errno(error: Errno) -> Self {
        Self::from_io(io::Error::from_raw_os_error(error.raw_os_error()))
    }

    fn from_memory(_error: MemoryError) -> Self {
        Self::Limit
    }
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed => f.write_str("boundary socket closed"),
            Self::Io(error) => write!(f, "boundary socket I/O error: {error}"),
            Self::Limit => write!(f, "boundary call memory exceeds {CALL_BYTES} bytes"),
            Self::Malformed => f.write_str("malformed boundary frame"),
            Self::Oversized => f.write_str("boundary request exceeds maximum size"),
        }
    }
}

impl core::error::Error for FrameError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Closed | Self::Limit | Self::Malformed | Self::Oversized => None,
        }
    }
}

/// Fair read-pass concurrency gate shared across node boundary connections.
#[derive(Debug, Clone)]
pub struct ReadGate(Arc<Gate>);

#[derive(Debug)]
struct Gate {
    free: Mutex<usize>,
    waiting: Condvar,
}

impl ReadGate {
    /// Allows `cores` concurrent store read passes at a time.
    pub fn new(cores: NonZeroUsize) -> Self {
        Self(Arc::new(Gate { free: Mutex::new(cores.get()), waiting: Condvar::new() }))
    }

    fn enter(&self) -> Permit {
        let mut free = self.0.free.lock();
        if *free == 0 {
            self.0.waiting.wait(&mut free);
        } else {
            *free -= 1;
        }
        Permit(self.clone())
    }
}

#[clippy::has_significant_drop]
#[derive(Debug)]
struct Permit(ReadGate);

impl Drop for Permit {
    fn drop(&mut self) {
        let gate = &self.0.0;
        let mut free = gate.free.lock();
        if !gate.waiting.notify_one() {
            *free += 1;
        }
    }
}

/// Read-gate lease shared between a streaming reply writer and its call budget.
#[derive(Debug, Default)]
pub struct Pass(Mutex<Option<Permit>>);

impl Pass {
    /// Acquires one permit from `gate` until `end` or `outside` releases it.
    pub fn begin(&self, gate: &ReadGate) {
        self.end();
        *self.0.lock() = Some(gate.enter());
    }

    /// Releases any held read-gate permit.
    pub fn end(&self) {
        *self.0.lock() = None;
    }

    /// Yields the held permit to a waiting reader before resuming.
    pub fn give_turn(&self) {
        let held = self.0.lock();
        let Some(Permit(ReadGate(gate))) = held.as_ref() else { return };
        // parking_lot never wakes spuriously; a notification hands the permit directly to the waiter.
        let mut free = gate.free.lock();
        if gate.waiting.notify_one() {
            gate.waiting.wait(&mut free);
        }
    }

    /// Runs `work` outside the read gate so blocking socket writes never hold a store permit.
    pub fn outside<T, F: FnOnce() -> T>(&self, work: F) -> T {
        let Some(permit) = self.0.lock().take() else { return work() };
        let gate = permit.0.clone();
        drop(permit);
        let result = work();
        self.begin(&gate);
        result
    }
}

/// Reads and decodes one length-prefixed request, charging both wire bytes and decoded allocations.
///
/// On `Err(FrameError::Oversized | FrameError::Limit)`, the 4-byte prefix has been consumed without
/// draining the payload; the caller must treat any error as fatal to that socket connection.
pub fn read_request<T: Decode>(
    mut socket: &UnixStream,
    max_request_bytes: usize,
    charge: &mut Charge,
) -> Result<Option<T>, FrameError> {
    let Some(size) = read_prefix(&mut socket)? else { return Ok(None) };
    let len = usize::try_from(size).expect("u32 request length fits usize");
    check_request_len(len, max_request_bytes)?;
    let mut frame = charge.split(0);
    let mut bytes = Vec::new();
    frame.reserve(&mut bytes, len).map_err(FrameError::from_memory)?;
    bytes.resize(len, 0);
    socket.read_exact(&mut bytes).map_err(FrameError::from_io)?;
    decode_charged_request(&bytes, charge).map(Some)
}

async fn read_prefix_async<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<Option<u32>, FrameError> {
    let mut prefix = [0_u8; PREFIX_BYTES];
    let read = stream.read(&mut prefix).await.map_err(FrameError::from_io)?;
    if read == 0 {
        return Ok(None);
    }
    if read < PREFIX_BYTES {
        let _ = stream
            .read_exact(prefix.get_mut(read..).expect("initial read fits within prefix"))
            .await
            .map_err(FrameError::from_io)?;
    }
    Ok(Some(u32::from_le_bytes(prefix)))
}

async fn read_raw_body_async<R: AsyncRead + Unpin>(
    stream: &mut R,
    len: usize,
    max_request_bytes: usize,
    charge: &mut Charge,
) -> Result<(Vec<u8>, Charge), FrameError> {
    check_request_len(len, max_request_bytes)?;
    let mut frame_charge = charge.split(0);
    let mut bytes = Vec::new();
    frame_charge.reserve(&mut bytes, len).map_err(FrameError::from_memory)?;
    bytes.resize(len, 0);
    let _ = stream.read_exact(&mut bytes).await.map_err(FrameError::from_io)?;
    Ok((bytes, frame_charge))
}

/// Asynchronously reads one length-prefixed raw request payload without decoding it, returning
/// the payload alongside its frame charge.
pub async fn read_raw_request_async<R: AsyncRead + Unpin>(
    stream: &mut R,
    max_request_bytes: usize,
    charge: &mut Charge,
) -> Result<Option<(Vec<u8>, Charge)>, FrameError> {
    let Some(size) = read_prefix_async(stream).await? else { return Ok(None) };
    let len = usize::try_from(size).expect("u32 request length fits usize");
    read_raw_body_async(stream, len, max_request_bytes, charge).await.map(Some)
}

/// Asynchronously reads and decodes one length-prefixed request, charging both wire bytes and
/// decoded allocations against `charge`.
pub async fn read_request_async<R: AsyncRead + Unpin, T: Decode>(
    stream: &mut R,
    max_request_bytes: usize,
    charge: &mut Charge,
) -> Result<Option<T>, FrameError> {
    let Some((bytes, frame_charge)) =
        read_raw_request_async(stream, max_request_bytes, charge).await?
    else {
        return Ok(None);
    };
    let value = decode_charged_request(&bytes, charge)?;
    drop(bytes);
    drop(frame_charge);
    Ok(Some(value))
}

/// Asynchronously reads one single-byte flow-control acknowledgement frame.
pub async fn read_ack_async<R: AsyncRead + Unpin>(stream: &mut R) -> Result<(), FrameError> {
    let mut ack = [0_u8; 1];
    let _ = stream.read_exact(&mut ack).await.map_err(FrameError::from_io)?;
    Ok(())
}

/// Asynchronously writes `payload` as one or more bounded `FRAME_BYTES` reply chunks.
pub async fn write_framed_async<W: AsyncWrite + Unpin>(
    stream: &mut W,
    payload: &[u8],
    kind: ReplyKind,
) -> Result<(), FrameError> {
    let total = payload.len();
    let mut offset: usize = 0;
    // Bound: each iteration writes one bounded frame chunk until the final `FramePosition::Last` frame.
    loop {
        let end = offset.saturating_add(MAX_FRAME_PAYLOAD).min(total);
        let chunk = payload.get(offset..end).expect("frame slice stays within payload");
        let position = if end == total { FramePosition::Last } else { FramePosition::More };
        let frame_kind = if offset == 0 { kind } else { ReplyKind::Reply };
        let header = encode_header(chunk.len(), frame_kind, position);
        stream.write_all(&header).await.map_err(FrameError::from_io)?;
        stream.write_all(chunk).await.map_err(FrameError::from_io)?;
        if matches!(position, FramePosition::Last) {
            return Ok(());
        }
        offset = end;
    }
}

/// Asynchronously sends one `SCM_RIGHTS` file descriptor over a non-blocking Unix stream.
pub async fn send_descriptor_async(
    stream: &tokio::net::UnixStream,
    descriptor: BorrowedFd<'_>,
) -> Result<(), FrameError> {
    stream
        .async_io(Interest::WRITABLE, || send_descriptor_once(stream.as_fd(), descriptor))
        .await
        .map_err(FrameError::from_io)
}

/// Node-side streaming reply encoder writing `FRAME_BYTES` chunks without buffering whole replies.
pub struct Frames<S> {
    pass: Arc<Pass>,
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    bytes: Vec<u8>,
    flags: u32,
    error: Option<io::Error>,
}

impl<S> Frames<S> {
    /// Creates a streaming frame writer over `socket` with one reusable `FRAME_BYTES` buffer.
    pub fn new(socket: Arc<S>, stream: fn(&S) -> &UnixStream) -> Self {
        let mut bytes = Vec::with_capacity(FRAME_BYTES);
        bytes.resize(PREFIX_BYTES, 0);
        Self { pass: Arc::default(), socket, stream, bytes, flags: 0, error: None }
    }

    /// Enters `gate` for the duration of a store pass.
    pub fn begin(&self, gate: &ReadGate) {
        self.pass.begin(gate);
    }

    /// Returns a handle to the active read-gate lease.
    pub fn pass(&self) -> Arc<Pass> {
        Arc::clone(&self.pass)
    }

    /// Wraps `budget` so pass checks yield turns on the read gate while `active` holds.
    pub fn budget<F: Fn() -> bool + Send + Sync + 'static>(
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

    /// Sends one file descriptor over the underlying Unix socket via `SCM_RIGHTS`.
    pub fn send_descriptor(&self, descriptor: BorrowedFd<'_>) -> Result<(), FrameError> {
        send_descriptor_once((self.stream)(&self.socket).as_fd(), descriptor)
            .map_err(FrameError::from_io)
    }

    /// Streams one complete value or error reply in `FRAME_BYTES` chunks.
    pub fn reply<T: Encode, E: Encode>(
        &mut self,
        result: Result<&T, &E>,
    ) -> Result<(), FrameError> {
        self.pass.end();
        match result {
            Ok(value) => {
                value.encode_to(self);
                self.finish_streamed::<E>(Ok(()))
            }
            Err(error) => self.finish_streamed(Err(error)),
        }
    }

    /// Streams one complete value or error reply and, on `Ok`, optionally sends one `SCM_RIGHTS` FD.
    pub fn reply_with_fd<T: Encode, E: Encode>(
        &mut self,
        result: Result<&T, &E>,
        descriptor: Option<BorrowedFd<'_>>,
    ) -> Result<(), FrameError> {
        self.reply(result)?;
        if result.is_ok()
            && let Some(fd) = descriptor
        {
            self.send_descriptor(fd)?;
        }
        Ok(())
    }

    /// Completes a reply whose body was streamed through `Output::write`, or supersedes it with `Err`.
    pub fn finish_streamed<E: Encode>(&mut self, result: Result<(), &E>) -> Result<(), FrameError> {
        self.pass.end();
        if let Err(error) = result {
            self.bytes.truncate(PREFIX_BYTES);
            self.flags = ERROR;
            error.encode_to(self);
        }
        self.flags |= LAST;
        self.flush(&[]);
        if let Some(error) = self.error.take() {
            return Err(FrameError::from_io(error));
        }
        Ok(())
    }

    fn flush(&mut self, tail: &[u8]) {
        if self.error.is_none() {
            let kind = if self.flags & ERROR != 0 { ReplyKind::Error } else { ReplyKind::Reply };
            let position =
                if self.flags & LAST != 0 { FramePosition::Last } else { FramePosition::More };
            *self.bytes.first_chunk_mut().expect("frame buffer begins with prefix") =
                encode_header(self.bytes.len() - PREFIX_BYTES + tail.len(), kind, position);
            self.error = self
                .pass
                .outside(|| write_both(&mut (self.stream)(&self.socket), &self.bytes, tail))
                .err();
        }
        self.flags = 0;
        self.bytes.truncate(PREFIX_BYTES);
    }
}

impl<S> fmt::Debug for Frames<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Frames")
            .field("buffered", &self.bytes.len())
            .field("flags", &self.flags)
            .finish_non_exhaustive()
    }
}

impl<S> Output for Frames<S> {
    fn write(&mut self, mut bytes: &[u8]) {
        // Bound: each iteration either appends the remainder or flushes one full `FRAME_BYTES` chunk.
        while !bytes.is_empty() && self.error.is_none() {
            let available = FRAME_BYTES - self.bytes.len();
            if bytes.len() < available {
                self.bytes.extend_from_slice(bytes);
                break;
            }
            let (part, rest) = bytes
                .split_at_checked(available)
                .expect("available bytes fit inside remaining slice");
            self.flush(part);
            bytes = rest;
        }
    }
}

/// Decodes one reply payload returned by `Wire::exchange_raw` using the boundary depth limit.
pub fn decode_reply<T: Decode>(bytes: &[u8]) -> Result<T, FrameError> {
    scale::decode_all_with_depth(
        bytes,
        3 * u32::from(scale::MAX_DEPTH) + 8,
        |_| Ok(()),
        |_error| FrameError::Malformed,
    )
}

/// Decodes one error payload returned by `Wire::exchange_raw`.
pub fn decode_error<E: Decode>(bytes: &[u8]) -> Result<E, FrameError> {
    scale::decode_all(bytes).map_err(|_error| FrameError::Malformed)
}

/// Raw reply payload returned by `Wire::exchange_raw` (`Ok` payload or `Err` error bytes).
pub type RawExchange = Result<Vec<u8>, Vec<u8>>;

/// Checks that an encoded request payload fits within `max_request_bytes` including its prefix.
pub const fn check_request_len(
    encoded_len: usize,
    max_request_bytes: usize,
) -> Result<(), FrameError> {
    if encoded_len > max_request_bytes.saturating_sub(PREFIX_BYTES) {
        return Err(FrameError::Oversized);
    }
    Ok(())
}

/// Client-side framed socket accumulating replies in the serving process without retaining buffers.
#[derive(Debug)]
pub struct Wire {
    socket: UnixStream,
}

impl Wire {
    /// Wraps a connected Unix stream for framed request/reply exchanges.
    pub const fn new(socket: UnixStream) -> Self {
        Self { socket }
    }

    /// Borrows the underlying connected Unix stream.
    pub const fn socket(&self) -> &UnixStream {
        &self.socket
    }

    /// Receives one `SCM_RIGHTS` file descriptor expected after a reply.
    pub fn receive_descriptor(&self) -> Result<OwnedFd, FrameError> {
        receive_scm_rights(&self.socket, FrameError::Malformed)
    }

    /// Receives one `SCM_RIGHTS` file descriptor, classifying `MSG_CTRUNC` as `EMFILE` descriptor
    /// exhaustion so boundary lanes can recover per call without tripping fatal wire handling.
    pub fn receive_descriptor_or_exhausted(&self) -> Result<OwnedFd, FrameError> {
        receive_scm_rights(&self.socket, FrameError::from_errno(Errno::MFILE))
    }

    /// Reads one server-initiated framed reply without sending a request first.
    pub fn read_raw(&mut self) -> Result<RawExchange, FrameError> {
        self.read_raw_with(|_| Ok(()))
    }

    /// Reads one server-initiated framed reply, calling `charge` with the peak buffer bytes before
    /// each growth allocation.
    pub fn read_raw_with<E: From<FrameError>, F: FnMut(usize) -> Result<(), E>>(
        &mut self,
        mut charge: F,
    ) -> Result<RawExchange, E> {
        let mut bytes = Vec::new();
        match self.read_into(&mut bytes, &mut charge)? {
            ReplyKind::Reply => Ok(Ok(bytes)),
            ReplyKind::Error => Ok(Err(bytes)),
        }
    }

    /// Sends one pre-encoded request and receives either raw reply bytes or raw error bytes.
    pub fn exchange_raw(
        &mut self,
        encoded_request: &[u8],
        max_request_bytes: usize,
    ) -> Result<RawExchange, FrameError> {
        self.send_raw(encoded_request, max_request_bytes)?;
        self.read_raw()
    }

    /// Writes one length-prefixed pre-encoded request without reading the reply yet.
    pub fn send_raw(
        &mut self,
        encoded_request: &[u8],
        max_request_bytes: usize,
    ) -> Result<(), FrameError> {
        check_request_len(encoded_request.len(), max_request_bytes)?;
        let size = u32::try_from(encoded_request.len()).expect("bounded request length fits u32");
        write_both(&mut self.socket, &size.to_le_bytes(), encoded_request)
            .map_err(FrameError::from_io)
    }

    /// Reads one framed reply over what `bytes` held, calling `charge` as
    /// [`Wire::read_raw_with`] does.
    pub fn read_into<E: From<FrameError>, F: FnMut(usize) -> Result<(), E>>(
        &mut self,
        bytes: &mut Vec<u8>,
        charge: &mut F,
    ) -> Result<ReplyKind, E> {
        let mut kind = ReplyKind::Reply;
        let mut start: usize = 0;
        // Bound: each iteration reads one frame until `LAST` or peer EOF.
        loop {
            let header = read_prefix(&mut &self.socket)?.ok_or(FrameError::Closed)?;
            if header & ERROR != 0 {
                // A failure mid-stream supersedes any earlier partial frames.
                start = 0;
                kind = ReplyKind::Error;
            }
            let count = usize::try_from(header & LENGTH_MASK).expect("frame count fits usize");
            if count > MAX_FRAME_PAYLOAD {
                return Err(E::from(FrameError::Malformed));
            }
            let needed = start.checked_add(count).ok_or(FrameError::Malformed)?;
            if needed > bytes.capacity() {
                let target = if header & LAST != 0 {
                    needed
                } else {
                    bytes.capacity().saturating_mul(2).max(needed)
                };
                charge(bytes.capacity().saturating_add(target))?;
                bytes.truncate(start);
                bytes.reserve_exact(target - start);
            }
            if needed > bytes.len() {
                bytes.resize(needed, 0);
            }
            self.socket
                .read_exact(
                    bytes.get_mut(start..needed).expect("the frame's bytes were just added"),
                )
                .map_err(FrameError::from_io)?;
            if header & LAST != 0 {
                bytes.truncate(needed);
                return Ok(kind);
            }
            start = needed;
        }
    }
}

/// Writes `head` and `tail` as one message, so a waiting reader wakes once for both.
fn write_both<W: io::Write>(socket: &mut W, head: &[u8], tail: &[u8]) -> io::Result<()> {
    let written = match socket.write_vectored(&[IoSlice::new(head), IoSlice::new(tail)]) {
        Err(error) if error.kind() == io::ErrorKind::Interrupted => 0,
        written => written?,
    };
    socket.write_all(head.get(written..).unwrap_or(&[]))?;
    socket.write_all(tail.get(written.saturating_sub(head.len())..).unwrap_or(&[]))
}

/// Reads one 4-byte little-endian frame prefix from `socket`, returning `Ok(None)` on clean EOF.
pub fn read_prefix(socket: &mut &UnixStream) -> Result<Option<u32>, FrameError> {
    let mut prefix = [0_u8; PREFIX_BYTES];
    // Bound: retry only interrupted reads before any byte arrives.
    let read = loop {
        match socket.read(&mut prefix) {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            result => break result.map_err(FrameError::from_io)?,
        }
    };
    if read == 0 {
        return Ok(None);
    }
    socket
        .read_exact(prefix.get_mut(read..).expect("initial read fits within prefix"))
        .map_err(FrameError::from_io)?;
    Ok(Some(u32::from_le_bytes(prefix)))
}

/// Performs one `sendmsg` transfer of a single `SCM_RIGHTS` file descriptor with a 1-byte marker.
///
/// Retries `EINTR` internally and returns raw `io::Error` (including `WouldBlock` on non-blocking
/// sockets) so both blocking `Frames` and async Tokio socket adapters share one implementation.
fn send_descriptor_once(socket: BorrowedFd<'_>, descriptor: BorrowedFd<'_>) -> io::Result<()> {
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = [core::mem::MaybeUninit::uninit(); SPACE];
    let rights = [descriptor];
    let sent = rustix::io::retry_on_intr(|| {
        let mut control = SendAncillaryBuffer::new(&mut space);
        assert!(control.push(SendAncillaryMessage::ScmRights(&rights)), "space for one descriptor");
        net::sendmsg(socket, &[IoSlice::new(&[0_u8])], &mut control, SendFlags::empty())
    })
    .map_err(|errno| io::Error::from_raw_os_error(errno.raw_os_error()))?;
    if sent != 1 {
        return Err(io::Error::from_raw_os_error(Errno::PIPE.raw_os_error()));
    }
    Ok(())
}

#[cfg(target_os = "linux")]
const fn recv_scm_flags() -> RecvFlags {
    RecvFlags::CMSG_CLOEXEC
}

#[cfg(not(target_os = "linux"))]
const fn recv_scm_flags() -> RecvFlags {
    RecvFlags::empty()
}

fn receive_scm_rights(
    socket: &UnixStream,
    on_truncation: FrameError,
) -> Result<OwnedFd, FrameError> {
    let flags = recv_scm_flags();
    #[expect(clippy::disallowed_types, reason = "rustix takes uninitialized ancillary storage")]
    let mut space = [core::mem::MaybeUninit::uninit(); SPACE];
    let mut marker = [0_u8; 1];
    // Bound: retry only interrupted recvmsg calls before the kernel delivers the marker and FD.
    loop {
        let mut control = RecvAncillaryBuffer::new(&mut space);
        match net::recvmsg(socket, &mut [IoSliceMut::new(&mut marker)], &mut control, flags) {
            Err(Errno::INTR) => {}
            Err(error) => return Err(FrameError::from_errno(error)),
            Ok(message) => {
                if message.bytes == 0 {
                    return Err(FrameError::Closed);
                }
                if message.flags.contains(ReturnFlags::CTRUNC) {
                    drain_scm_rights(&mut control);
                    return Err(on_truncation);
                }
                let Some(RecvAncillaryMessage::ScmRights(mut rights)) = control.drain().next()
                else {
                    return Err(FrameError::Malformed);
                };
                let descriptor = rights.next().ok_or(FrameError::Malformed)?;
                if rights.next().is_some() {
                    return Err(FrameError::Malformed);
                }
                return Ok(descriptor);
            }
        }
    }
}

fn drain_scm_rights(control: &mut RecvAncillaryBuffer<'_>) {
    for ancillary in control.drain() {
        if let RecvAncillaryMessage::ScmRights(rights) = ancillary {
            for descriptor in rights {
                drop(descriptor);
            }
        }
    }
}
