//! Bounded streaming SCALE framing and `SCM_RIGHTS` descriptor transfer over Unix sockets.

use core::fmt;
use core::num::NonZeroUsize;
use std::io::{self, IoSlice, Read as _};
use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, Output};
use parking_lot::{Condvar, Mutex};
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

/// Asynchronously reads the length of the next length-prefixed payload, before its bytes.
pub async fn read_request_len_async<R: AsyncRead + Unpin>(
    stream: &mut R,
    max_request_bytes: usize,
) -> Result<Option<usize>, FrameError> {
    let Some(size) = read_prefix_async(stream).await? else { return Ok(None) };
    let len = usize::try_from(size).expect("u32 request length fits usize");
    check_request_len(len, max_request_bytes)?;
    Ok(Some(len))
}

/// Asynchronously reads one length-prefixed raw request payload without decoding it, returning
/// the payload alongside its frame charge.
pub async fn read_raw_request_async<R: AsyncRead + Unpin>(
    stream: &mut R,
    max_request_bytes: usize,
    charge: &mut Charge,
) -> Result<Option<(Vec<u8>, Charge)>, FrameError> {
    let Some(len) = read_request_len_async(stream, max_request_bytes).await? else {
        return Ok(None);
    };
    let mut frame_charge = charge.split(0);
    let mut bytes = Vec::new();
    frame_charge.reserve(&mut bytes, len).map_err(FrameError::from_memory)?;
    bytes.resize(len, 0);
    let _ = stream.read_exact(&mut bytes).await.map_err(FrameError::from_io)?;
    Ok(Some((bytes, frame_charge)))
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
        write_both_async(stream, &header, chunk).await.map_err(FrameError::from_io)?;
        if matches!(position, FramePosition::Last) {
            return Ok(());
        }
        offset = end;
    }
}

/// Writes `head` and `tail` as [`write_both`] does.
async fn write_both_async<W: AsyncWrite + Unpin>(
    stream: &mut W,
    head: &[u8],
    tail: &[u8],
) -> io::Result<()> {
    let written = stream.write_vectored(&[IoSlice::new(head), IoSlice::new(tail)]).await?;
    stream.write_all(head.get(written..).unwrap_or(&[])).await?;
    stream.write_all(tail.get(written.saturating_sub(head.len())..).unwrap_or(&[])).await
}

/// Asynchronously writes one length-prefixed pre-encoded request.
pub async fn write_request_async<W: AsyncWrite + Unpin>(
    stream: &mut W,
    encoded_request: &[u8],
    max_request_bytes: usize,
) -> Result<(), FrameError> {
    check_request_len(encoded_request.len(), max_request_bytes)?;
    let size = u32::try_from(encoded_request.len()).expect("bounded request length fits u32");
    write_both_async(stream, &size.to_le_bytes(), encoded_request)
        .await
        .map_err(FrameError::from_io)
}

/// Asynchronously reads one framed reply.
pub async fn read_raw_async<R: AsyncRead + Unpin>(
    stream: &mut R,
) -> Result<RawExchange, FrameError> {
    let mut bytes = Vec::new();
    let mut reply = Reply::new(&mut bytes);
    // Bound: each iteration reads one frame until `LAST` or peer EOF.
    loop {
        let header = read_prefix_async(stream).await?.ok_or(FrameError::Closed)?;
        let _ = stream.read_exact(reply.room(header)?).await.map_err(FrameError::from_io)?;
        if header & LAST != 0 {
            return Ok(match reply.kind {
                ReplyKind::Reply => Ok(bytes),
                ReplyKind::Error => Err(bytes),
            });
        }
    }
}

/// Asynchronously sends one `SCM_RIGHTS` file descriptor over a non-blocking Unix stream.
pub async fn send_descriptor_async(
    stream: &tokio::net::UnixStream,
    descriptor: BorrowedFd<'_>,
) -> Result<(), FrameError> {
    stream
        .async_io(Interest::WRITABLE, || {
            shukuzo_platform::socket::send(stream, &[0], &[descriptor])
        })
        .await
        .map_err(FrameError::from_io)
}

/// Receives one file descriptor as [`Wire::receive_descriptor`] does, over a non-blocking stream.
pub async fn receive_descriptor_async(
    stream: &tokio::net::UnixStream,
) -> Result<OwnedFd, FrameError> {
    stream
        .async_io(Interest::READABLE, || shukuzo_platform::socket::receive(stream, &mut [0]))
        .await
        .map_err(FrameError::from_io)
        .and_then(only_descriptor)
}

fn only_descriptor(
    received: (usize, [Option<OwnedFd>; shukuzo_platform::socket::RIGHTS]),
) -> Result<OwnedFd, FrameError> {
    let (count, descriptors) = received;
    if count == 0 {
        return Err(FrameError::Closed);
    }
    let [Some(descriptor), None, ..] = descriptors else { return Err(FrameError::Malformed) };
    Ok(descriptor)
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
    /// Creates a streaming frame writer over `socket`. The first reply makes the one `FRAME_BYTES`
    /// buffer that all of them use.
    pub fn new(socket: Arc<S>, stream: fn(&S) -> &UnixStream) -> Self {
        let bytes = vec![0; PREFIX_BYTES];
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
        shukuzo_platform::socket::send((self.stream)(&self.socket), &[0], &[descriptor])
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
                self.bytes.reserve_exact(available);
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

    /// Receives the one file descriptor that follows a reply.
    ///
    /// A process out of descriptors fails with `EMFILE` and can go on with the lane.
    pub fn receive_descriptor(&self) -> Result<OwnedFd, FrameError> {
        shukuzo_platform::socket::receive(&self.socket, &mut [0])
            .map_err(FrameError::from_io)
            .and_then(only_descriptor)
    }

    /// Sends one pre-encoded request and receives either raw reply bytes or raw error bytes.
    pub fn exchange_raw(
        &mut self,
        encoded_request: &[u8],
        max_request_bytes: usize,
    ) -> Result<RawExchange, FrameError> {
        self.send_raw(encoded_request, max_request_bytes)?;
        let mut bytes = Vec::new();
        Ok(match self.read_into(&mut bytes)? {
            ReplyKind::Reply => Ok(bytes),
            ReplyKind::Error => Err(bytes),
        })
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

    /// Reads one framed reply over what `bytes` held.
    pub fn read_into(&mut self, bytes: &mut Vec<u8>) -> Result<ReplyKind, FrameError> {
        let mut reply = Reply::new(bytes);
        // Bound: each iteration reads one frame until `LAST` or peer EOF.
        loop {
            let header = read_prefix(&mut &self.socket)?.ok_or(FrameError::Closed)?;
            self.socket.read_exact(reply.room(header)?).map_err(FrameError::from_io)?;
            if header & LAST != 0 {
                return Ok(reply.kind);
            }
        }
    }

    /// Gives the socket back.
    pub fn into_socket(self) -> UnixStream {
        self.socket
    }
}

/// A framed reply as its frames arrive.
struct Reply<'reply> {
    bytes: &'reply mut Vec<u8>,
    /// Bytes of the reply so far, which `bytes` may outgrow.
    end: usize,
    kind: ReplyKind,
}

impl<'reply> Reply<'reply> {
    const fn new(bytes: &'reply mut Vec<u8>) -> Self {
        Self { bytes, end: 0, kind: ReplyKind::Reply }
    }

    /// The room for the payload of the frame that `header` announces.
    fn room(&mut self, header: u32) -> Result<&mut [u8], FrameError> {
        if header & ERROR != 0 {
            // A failure mid-stream supersedes any earlier partial frames.
            self.end = 0;
            self.kind = ReplyKind::Error;
        }
        let count = usize::try_from(header & LENGTH_MASK).expect("frame count fits usize");
        if count > MAX_FRAME_PAYLOAD {
            return Err(FrameError::Malformed);
        }
        let last = header & LAST != 0;
        let start = self.end;
        self.end = start.checked_add(count).ok_or(FrameError::Malformed)?;
        let held = self.bytes.capacity();
        if self.end > held {
            let capacity = if last { self.end } else { held.saturating_mul(2).max(self.end) };
            self.bytes.truncate(start);
            self.bytes.reserve_exact(capacity - start);
        }
        if self.end > self.bytes.len() || last {
            self.bytes.resize(self.end, 0);
        }
        Ok(self.bytes.get_mut(start..self.end).expect("the buffer holds the frame"))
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
