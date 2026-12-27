// Copyright 2020 Parity Technologies (UK) Ltd.
// Copyright 2023 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! Substream-related helper code.

use crate::{
    codec::ProtocolCodec, error::SubstreamError, protocol::Direction, transport::tcp,
    types::SubstreamId, yamux, PeerId,
};

#[cfg(feature = "quic")]
use crate::transport::quic;
#[cfg(feature = "webrtc")]
use crate::transport::webrtc;
#[cfg(feature = "websocket")]
use crate::transport::websocket;

use bytes::{Buf, Bytes, BytesMut};
use futures::{future::BoxFuture, FutureExt, Sink, Stream};
use tokio::{
    io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf},
    sync::{OwnedSemaphorePermit, Semaphore, SemaphorePermit},
    time::{Instant, Interval},
};
use unsigned_varint::{decode, encode};

use std::{
    collections::{hash_map::Entry, HashMap, VecDeque},
    fmt,
    hash::Hash,
    io::ErrorKind,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

/// Logging target for the file.
const LOG_TARGET: &str = "litep2p::substream";

macro_rules! poll_flush {
    ($substream:expr, $cx:ident) => {{
        match $substream {
            SubstreamType::Tcp(substream) => Pin::new(substream).poll_flush($cx),
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(substream) => Pin::new(substream).poll_flush($cx),
            #[cfg(feature = "quic")]
            SubstreamType::Quic(substream) => Pin::new(substream).poll_flush($cx),
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(substream) => Pin::new(substream).poll_flush($cx),
            #[cfg(test)]
            SubstreamType::Mock(_) => unreachable!(),
        }
    }};
}

macro_rules! poll_write {
    ($substream:expr, $cx:ident, $frame:expr) => {{
        match $substream {
            SubstreamType::Tcp(substream) => Pin::new(substream).poll_write($cx, $frame),
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(substream) => Pin::new(substream).poll_write($cx, $frame),
            #[cfg(feature = "quic")]
            SubstreamType::Quic(substream) => Pin::new(substream).poll_write($cx, $frame),
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(substream) => Pin::new(substream).poll_write($cx, $frame),
            #[cfg(test)]
            SubstreamType::Mock(_) => unreachable!(),
        }
    }};
}

macro_rules! poll_read {
    ($substream:expr, $cx:ident, $buffer:expr) => {{
        match $substream {
            SubstreamType::Tcp(substream) => Pin::new(substream).poll_read($cx, $buffer),
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(substream) => Pin::new(substream).poll_read($cx, $buffer),
            #[cfg(feature = "quic")]
            SubstreamType::Quic(substream) => Pin::new(substream).poll_read($cx, $buffer),
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(substream) => Pin::new(substream).poll_read($cx, $buffer),
            #[cfg(test)]
            SubstreamType::Mock(_) => unreachable!(),
        }
    }};
}

macro_rules! poll_shutdown {
    ($substream:expr, $cx:ident) => {{
        match $substream {
            SubstreamType::Tcp(substream) => Pin::new(substream).poll_shutdown($cx),
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(substream) => Pin::new(substream).poll_shutdown($cx),
            #[cfg(feature = "quic")]
            SubstreamType::Quic(substream) => Pin::new(substream).poll_shutdown($cx),
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(substream) => Pin::new(substream).poll_shutdown($cx),
            #[cfg(test)]
            SubstreamType::Mock(substream) => {
                let _ = Pin::new(substream).poll_close($cx);
                todo!();
            }
        }
    }};
}

macro_rules! delegate_poll_next {
    ($substream:expr, $cx:ident) => {{
        #[cfg(test)]
        if let SubstreamType::Mock(inner) = $substream {
            return Pin::new(inner).poll_next($cx);
        }
    }};
}

macro_rules! delegate_poll_ready {
    ($substream:expr, $cx:ident) => {{
        #[cfg(test)]
        if let SubstreamType::Mock(inner) = $substream {
            return Pin::new(inner).poll_ready($cx);
        }
    }};
}

macro_rules! delegate_start_send {
    ($substream:expr, $item:ident) => {{
        #[cfg(test)]
        if let SubstreamType::Mock(inner) = $substream {
            return Pin::new(inner).start_send($item);
        }
    }};
}

macro_rules! delegate_poll_flush {
    ($substream:expr, $cx:ident) => {{
        #[cfg(test)]
        if let SubstreamType::Mock(inner) = $substream {
            return Pin::new(inner).poll_flush($cx);
        }
    }};
}

macro_rules! check_size {
    ($max_size:expr, $size:expr) => {{
        if let Some(max_size) = $max_size {
            if $size > max_size {
                return Err(SubstreamError::IoError(ErrorKind::PermissionDenied).into());
            }
        }
    }};
}

/// Substream type.
enum SubstreamType {
    Tcp(tcp::Substream),
    #[cfg(feature = "websocket")]
    WebSocket(websocket::Substream),
    #[cfg(feature = "quic")]
    Quic(quic::Substream),
    #[cfg(feature = "webrtc")]
    WebRtc(webrtc::Substream),
    #[cfg(test)]
    Mock(Box<dyn crate::mock::substream::Substream>),
}

impl fmt::Debug for SubstreamType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(_) => write!(f, "Tcp"),
            #[cfg(feature = "websocket")]
            Self::WebSocket(_) => write!(f, "WebSocket"),
            #[cfg(feature = "quic")]
            Self::Quic(_) => write!(f, "Quic"),
            #[cfg(feature = "webrtc")]
            Self::WebRtc(_) => write!(f, "WebRtc"),
            #[cfg(test)]
            Self::Mock(_) => write!(f, "Mock"),
        }
    }
}

/// Bytes of messages a substream holds in either direction before it waits.
const BACKPRESSURE_BOUNDARY: usize = 65536;

/// The first allocation for a message.
const FIRST_READ: usize = 4096;

/// How long an unfinished message keeps its room while others wait for theirs.
const TURN: Duration = Duration::from_secs(15);

/// Room for the unfinished messages of all inbound substreams, in bytes.
static ROOM: Semaphore = Semaphore::const_new(yamux::CONNECTION_WINDOW);

/// Room of one message, either shared globally or held for a notification protocol.
enum Permit {
    Shared(SemaphorePermit<'static>),
    Owned(OwnedSemaphorePermit, Arc<Semaphore>),
}

/// Room of one message, given back when it is complete (or transferred with a notification).
struct Room {
    permit: Permit,
    turn: Interval,
}

impl Room {
    async fn take(size: usize) -> Self {
        let bytes = size.min(yamux::CONNECTION_WINDOW) as u32;
        Self {
            permit: Permit::Shared(ROOM.acquire_many(bytes).await.expect("semaphore is never closed")),
            turn: tokio::time::interval_at(Instant::now() + TURN, TURN),
        }
    }

    async fn take_owned(room: Arc<Semaphore>, size: usize) -> Self {
        let bytes = size.try_into().expect("a notification is below 4 GiB; qed");
        let permit = Arc::clone(&room)
            .acquire_many_owned(bytes)
            .await
            .expect("the semaphore is never closed; qed");
        Self {
            permit: Permit::Owned(permit, room),
            turn: tokio::time::interval_at(Instant::now() + TURN, TURN),
        }
    }

    fn available_permits(&self) -> usize {
        match &self.permit {
            Permit::Shared(_) => ROOM.available_permits(),
            Permit::Owned(_, room) => room.available_permits(),
        }
    }
}

/// How much of a message may be read.
enum Share {
    /// What every substream may hold.
    Boundary,
    /// Waiting for room for all of it.
    Requested(BoxFuture<'static, Room>),
    /// All of an inbound message.
    Room(Room),
}

/// A message of which a part has arrived.
struct Message {
    size: usize,
    buffer: BytesMut,
    filled: usize,
    share: Share,
}

impl Message {
    fn new(size: usize) -> Self {
        Self {
            size,
            buffer: BytesMut::zeroed(size.min(FIRST_READ)),
            filled: 0,
            share: Share::Boundary,
        }
    }

    fn grow(&mut self, len: usize) {
        let mut buffer = BytesMut::zeroed(len.min(self.size));
        buffer[..self.filled].copy_from_slice(&self.buffer);
        self.buffer = buffer;
    }

    /// Wait until more of the message may be read, or until notification room is granted.
    fn poll_room(
        &mut self,
        direction: Direction,
        notif_room: Option<&Arc<Semaphore>>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        loop {
            match &mut self.share {
                Share::Boundary if self.filled < self.buffer.len() => return Poll::Ready(()),
                Share::Boundary
                    if self.filled < BACKPRESSURE_BOUNDARY && self.filled < self.size =>
                    self.grow((2 * self.filled).min(BACKPRESSURE_BOUNDARY)),
                Share::Boundary => match notif_room {
                    Some(room) =>
                        self.share =
                            Share::Requested(Room::take_owned(Arc::clone(room), self.size).boxed()),
                    None if self.filled == self.size => return Poll::Ready(()),
                    None => match direction {
                        Direction::Inbound =>
                            self.share = Share::Requested(Room::take(self.size).boxed()),
                        Direction::Outbound(_) => self.grow(self.size),
                    },
                },
                Share::Requested(room) => {
                    self.share = Share::Room(futures::ready!(room.poll_unpin(cx)));
                    if self.buffer.len() < self.size {
                        self.grow(self.size);
                    }
                }
                Share::Room(_) => return Poll::Ready(()),
            }
        }
    }

    /// Whether the turn is over and no room is left, as when others wait for it.
    fn is_due(&mut self, cx: &mut Context<'_>) -> bool {
        let Share::Room(room) = &mut self.share else {
            return false;
        };
        while room.turn.poll_tick(cx).is_ready() {
            if room.available_permits() == 0 {
                return true;
            }
        }
        false
    }
}

/// What has arrived on a substream of length-prefixed messages.
enum Incoming {
    /// The first bytes of a length.
    Length {
        bytes: [u8; 10],
        filled: usize,
    },
    Message(Message),
    /// A message was refused or cut off, nothing after it is read.
    Ended,
}

impl Incoming {
    const NEXT: Self = Self::Length {
        bytes: [0; 10],
        filled: 0,
    };
}

/// `Litep2p` substream type.
///
/// Implements [`tokio::io::AsyncRead`]/[`tokio::io::AsyncWrite`] traits which can be wrapped
/// in a `Framed` to implement a custom codec.
///
/// In case a codec for the protocol was specified,
/// [`Sink::send()`](futures::Sink)/[`Stream::next()`](futures::Stream) are also provided which
/// implement the necessary framing to read/write codec-encoded messages from the underlying socket.
pub struct Substream {
    /// Remote peer ID.
    peer: PeerId,

    // Inner substream.
    substream: SubstreamType,

    /// Substream ID.
    substream_id: SubstreamId,

    /// Protocol codec.
    codec: ProtocolCodec,

    pending_out_frames: VecDeque<Bytes>,
    pending_out_bytes: usize,
    pending_out_frame: Option<Bytes>,

    read_buffer: BytesMut,
    offset: usize,

    direction: Direction,
    incoming: Incoming,
}

impl fmt::Debug for Substream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Substream")
            .field("peer", &self.peer)
            .field("substream_id", &self.substream_id)
            .field("codec", &self.codec)
            .field("protocol", &self.substream)
            .finish()
    }
}

impl Substream {
    /// Create new [`Substream`].
    fn new(
        peer: PeerId,
        substream_id: SubstreamId,
        direction: Direction,
        substream: SubstreamType,
        codec: ProtocolCodec,
    ) -> Self {
        Self {
            peer,
            substream,
            codec,
            substream_id,
            read_buffer: match codec {
                ProtocolCodec::Identity(payload_size) => BytesMut::zeroed(payload_size),
                _ => BytesMut::new(),
            },
            offset: 0usize,
            direction,
            incoming: Incoming::NEXT,
            pending_out_bytes: 0usize,
            pending_out_frames: VecDeque::new(),
            pending_out_frame: None,
        }
    }

    /// Create new [`Substream`] for TCP.
    pub(crate) fn new_tcp(
        peer: PeerId,
        substream_id: SubstreamId,
        direction: Direction,
        substream: tcp::Substream,
        codec: ProtocolCodec,
    ) -> Self {
        tracing::trace!(target: LOG_TARGET, ?peer, ?codec, "create new substream for tcp");

        Self::new(
            peer,
            substream_id,
            direction,
            SubstreamType::Tcp(substream),
            codec,
        )
    }

    /// Create new [`Substream`] for WebSocket.
    #[cfg(feature = "websocket")]
    pub(crate) fn new_websocket(
        peer: PeerId,
        substream_id: SubstreamId,
        direction: Direction,
        substream: websocket::Substream,
        codec: ProtocolCodec,
    ) -> Self {
        tracing::trace!(target: LOG_TARGET, ?peer, ?codec, "create new substream for websocket");

        Self::new(
            peer,
            substream_id,
            direction,
            SubstreamType::WebSocket(substream),
            codec,
        )
    }

    /// Create new [`Substream`] for QUIC.
    #[cfg(feature = "quic")]
    pub(crate) fn new_quic(
        peer: PeerId,
        substream_id: SubstreamId,
        substream: quic::Substream,
        codec: ProtocolCodec,
    ) -> Self {
        tracing::trace!(target: LOG_TARGET, ?peer, ?codec, "create new substream for quic");

        Self::new(peer, substream_id, SubstreamType::Quic(substream), codec)
    }

    /// Create new [`Substream`] for WebRTC.
    #[cfg(feature = "webrtc")]
    pub(crate) fn new_webrtc(
        peer: PeerId,
        substream_id: SubstreamId,
        substream: webrtc::Substream,
        codec: ProtocolCodec,
    ) -> Self {
        tracing::trace!(target: LOG_TARGET, ?peer, ?codec, "create new substream for webrtc");

        Self::new(peer, substream_id, SubstreamType::WebRtc(substream), codec)
    }

    /// Create new [`Substream`] for mocking.
    #[cfg(test)]
    pub(crate) fn new_mock(
        peer: PeerId,
        substream_id: SubstreamId,
        substream: Box<dyn crate::mock::substream::Substream>,
    ) -> Self {
        tracing::trace!(target: LOG_TARGET, ?peer, "create new substream for mocking");

        Self::new(
            peer,
            substream_id,
            Direction::Inbound,
            SubstreamType::Mock(substream),
            ProtocolCodec::Unspecified,
        )
    }

    /// Read the next length-prefixed notification, reserving its bytes from `notif_room` before
    /// reading past [`BACKPRESSURE_BOUNDARY`] and transferring that permit with the payload.
    pub(crate) fn poll_notification(
        &mut self,
        notif_room: &Arc<Semaphore>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(BytesMut, OwnedSemaphorePermit), SubstreamError>>> {
        #[cfg(test)]
        if let SubstreamType::Mock(inner) = &mut self.substream {
            loop {
                match &mut self.incoming {
                    Incoming::Length { .. } => match futures::ready!(Pin::new(&mut *inner).poll_next(cx)) {
                        None => return self.end_notification(None),
                        Some(Err(error)) => return self.end_notification(Some(error)),
                        Some(Ok(buffer)) if buffer.is_empty() => {
                            let permit = Arc::clone(notif_room)
                                .try_acquire_many_owned(0)
                                .expect("the semaphore is never closed; qed");
                            return Poll::Ready(Some(Ok((buffer, permit))));
                        }
                        Some(Ok(buffer)) => {
                            let size = buffer.len();
                            self.incoming = Incoming::Message(Message {
                                size,
                                buffer,
                                filled: size,
                                share: Share::Boundary,
                            });
                        }
                    },
                    Incoming::Message(message) => {
                        futures::ready!(message.poll_room(self.direction, Some(notif_room), cx));
                        let buffer = std::mem::take(&mut message.buffer);
                        let permit = match std::mem::replace(&mut self.incoming, Incoming::NEXT) {
                            Incoming::Message(Message {
                                share: Share::Room(Room { permit: Permit::Owned(permit, _), .. }),
                                ..
                            }) => permit,
                            _ => unreachable!("notification room was acquired"),
                        };
                        return Poll::Ready(Some(Ok((buffer, permit))));
                    }
                    Incoming::Ended => return Poll::Ready(None),
                }
            }
        }

        let ProtocolCodec::UnsignedVarint(max_size) = self.codec else {
            panic!("notification substream requires unsigned varint codec");
        };
        match futures::ready!(self.poll_framed(max_size, Some(notif_room), cx)) {
            None => Poll::Ready(None),
            Some(Err(error)) => Poll::Ready(Some(Err(error))),
            Some(Ok((buffer, permit))) => Poll::Ready(Some(Ok((
                buffer,
                permit.expect("notification poll acquires room"),
            )))),
        }
    }

    /// Read the next length-prefixed message, of at most `max_size` bytes.
    pub(crate) fn poll_message(
        &mut self,
        max_size: Option<usize>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<BytesMut, SubstreamError>>> {
        delegate_poll_next!(&mut self.substream, cx);

        match futures::ready!(self.poll_framed(max_size, None, cx)) {
            None => Poll::Ready(None),
            Some(Err(error)) => Poll::Ready(Some(Err(error))),
            Some(Ok((buffer, _))) => Poll::Ready(Some(Ok(buffer))),
        }
    }

    fn poll_framed(
        &mut self,
        max_size: Option<usize>,
        notif_room: Option<&Arc<Semaphore>>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<(BytesMut, Option<OwnedSemaphorePermit>), SubstreamError>>> {
        loop {
            match &mut self.incoming {
                Incoming::Length { bytes, filled } => {
                    let mut read_buf = ReadBuf::new(&mut bytes[*filled..=*filled]);

                    match futures::ready!(poll_read!(&mut self.substream, cx, &mut read_buf)) {
                        Err(error) =>
                            return self.end_framed(match error.into() {
                                error @ SubstreamError::NegotiationError(_) => Some(error),
                                _ => None,
                            }),
                        Ok(_) if read_buf.filled().is_empty() => return self.end_framed(None),
                        Ok(_) => *filled += 1,
                    }

                    match read_payload_size(&bytes[..*filled]) {
                        Err(ReadError::NotEnoughBytes) => {}
                        Ok((0, _)) => {
                            self.incoming = Incoming::NEXT;
                            let permit = notif_room.map(|room| {
                                Arc::clone(room)
                                    .try_acquire_many_owned(0)
                                    .expect("the semaphore is never closed; qed")
                            });
                            return Poll::Ready(Some(Ok((BytesMut::new(), permit))));
                        }
                        Ok((size, _)) if max_size.is_none_or(|max_size| size <= max_size) =>
                            self.incoming = Incoming::Message(Message::new(size)),
                        Ok(_) | Err(_) => return self.refuse_framed(),
                    }
                }
                Incoming::Message(message) => {
                    futures::ready!(message.poll_room(self.direction, notif_room, cx));

                    if message.filled < message.size {
                        let mut read_buf = ReadBuf::new(&mut message.buffer[message.filled..]);
                        let read = poll_read!(&mut self.substream, cx, &mut read_buf);
                        match read.map_ok(|()| read_buf.filled().len()) {
                            Poll::Pending if message.is_due(cx) => return self.refuse_framed(),
                            Poll::Pending => return Poll::Pending,
                            Poll::Ready(Err(_) | Ok(0)) => return self.end_framed(None),
                            Poll::Ready(Ok(read)) => message.filled += read,
                        }
                    }

                    if message.filled == message.size {
                        if notif_room.is_some() && !matches!(message.share, Share::Room(_)) {
                            continue;
                        }
                        let buffer = std::mem::take(&mut message.buffer);
                        let permit = match std::mem::replace(&mut self.incoming, Incoming::NEXT) {
                            Incoming::Message(Message {
                                share: Share::Room(Room { permit: Permit::Owned(permit, _), .. }),
                                ..
                            }) => Some(permit),
                            _ => None,
                        };
                        return Poll::Ready(Some(Ok((buffer, permit))));
                    }
                }
                Incoming::Ended => return Poll::Ready(None),
            }
        }
    }

    fn refuse_framed(
        &mut self,
    ) -> Poll<Option<Result<(BytesMut, Option<OwnedSemaphorePermit>), SubstreamError>>> {
        let error = SubstreamError::ReadFailure(Some(self.substream_id));
        self.end_framed(Some(error))
    }

    /// Give back what the unfinished message holds.
    fn end_framed(
        &mut self,
        error: Option<SubstreamError>,
    ) -> Poll<Option<Result<(BytesMut, Option<OwnedSemaphorePermit>), SubstreamError>>> {
        self.incoming = Incoming::Ended;
        Poll::Ready(error.map(Err))
    }

    #[cfg(test)]
    fn end_notification(
        &mut self,
        error: Option<SubstreamError>,
    ) -> Poll<Option<Result<(BytesMut, OwnedSemaphorePermit), SubstreamError>>> {
        self.incoming = Incoming::Ended;
        Poll::Ready(error.map(Err))
    }

    /// Close the substream.
    pub async fn close(mut self) {
        // Release any unfinished message and its room before waiting on shutdown.
        self.incoming = Incoming::Ended;
        let _ = match self.substream {
            SubstreamType::Tcp(mut substream) => substream.shutdown().await,
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(mut substream) => substream.shutdown().await,
            #[cfg(feature = "quic")]
            SubstreamType::Quic(mut substream) => substream.shutdown().await,
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(mut substream) => substream.shutdown().await,
            #[cfg(test)]
            SubstreamType::Mock(mut substream) => {
                let _ = futures::SinkExt::close(&mut substream).await;
                Ok(())
            }
        };
    }

    /// Send identity payload to remote peer.
    async fn send_identity_payload<T: AsyncWrite + Unpin>(
        io: &mut T,
        payload_size: usize,
        payload: Bytes,
    ) -> Result<(), SubstreamError> {
        if payload.len() != payload_size {
            return Err(SubstreamError::IoError(ErrorKind::PermissionDenied));
        }

        io.write_all(&payload).await.map_err(|_| SubstreamError::ConnectionClosed)?;

        // Flush the stream.
        io.flush().await.map_err(From::from)
    }

    /// Send unsigned varint payload to remote peer.
    async fn send_unsigned_varint_payload<T: AsyncWrite + Unpin>(
        io: &mut T,
        bytes: Bytes,
        max_size: Option<usize>,
    ) -> Result<(), SubstreamError> {
        if let Some(max_size) = max_size {
            if bytes.len() > max_size {
                return Err(SubstreamError::IoError(ErrorKind::PermissionDenied));
            }
        }

        // Write the length of the frame.
        let mut buffer = unsigned_varint::encode::usize_buffer();
        let encoded_len = unsigned_varint::encode::usize(bytes.len(), &mut buffer).len();
        io.write_all(&buffer[..encoded_len]).await?;

        // Write the frame.
        io.write_all(bytes.as_ref()).await?;

        // Flush the stream.
        io.flush().await.map_err(From::from)
    }

    /// Send framed data to remote peer.
    ///
    /// This function may be faster than the provided [`futures::Sink`] implementation for
    /// [`Substream`] as it has direct access to the API of the underlying socket as opposed
    /// to going through [`tokio::io::AsyncWrite`].
    ///
    /// # Cancel safety
    ///
    /// This method is not cancellation safe. If that is required, use the provided
    /// [`futures::Sink`] implementation.
    ///
    /// # Panics
    ///
    /// Panics if no codec is provided.
    pub async fn send_framed(&mut self, bytes: Bytes) -> Result<(), SubstreamError> {
        tracing::trace!(
            target: LOG_TARGET,
            peer = ?self.peer,
            codec = ?self.codec,
            frame_len = ?bytes.len(),
            "send framed"
        );

        match &mut self.substream {
            #[cfg(test)]
            SubstreamType::Mock(ref mut substream) =>
                futures::SinkExt::send(substream, bytes).await,
            SubstreamType::Tcp(ref mut substream) => match self.codec {
                ProtocolCodec::Unspecified => panic!("codec is unspecified"),
                ProtocolCodec::Identity(payload_size) =>
                    Self::send_identity_payload(substream, payload_size, bytes).await,
                ProtocolCodec::UnsignedVarint(max_size) =>
                    Self::send_unsigned_varint_payload(substream, bytes, max_size).await,
            },
            #[cfg(feature = "websocket")]
            SubstreamType::WebSocket(ref mut substream) => match self.codec {
                ProtocolCodec::Unspecified => panic!("codec is unspecified"),
                ProtocolCodec::Identity(payload_size) =>
                    Self::send_identity_payload(substream, payload_size, bytes).await,
                ProtocolCodec::UnsignedVarint(max_size) =>
                    Self::send_unsigned_varint_payload(substream, bytes, max_size).await,
            },
            #[cfg(feature = "quic")]
            SubstreamType::Quic(ref mut substream) => match self.codec {
                ProtocolCodec::Unspecified => panic!("codec is unspecified"),
                ProtocolCodec::Identity(payload_size) =>
                    Self::send_identity_payload(substream, payload_size, bytes).await,
                ProtocolCodec::UnsignedVarint(max_size) => {
                    check_size!(max_size, bytes.len());

                    let mut buffer = unsigned_varint::encode::usize_buffer();
                    let len = unsigned_varint::encode::usize(bytes.len(), &mut buffer);
                    let len = BytesMut::from(len);

                    substream.write_all_chunks(&mut [len.freeze(), bytes]).await
                }
            },
            #[cfg(feature = "webrtc")]
            SubstreamType::WebRtc(ref mut substream) => match self.codec {
                ProtocolCodec::Unspecified => panic!("codec is unspecified"),
                ProtocolCodec::Identity(payload_size) =>
                    Self::send_identity_payload(substream, payload_size, bytes).await,
                ProtocolCodec::UnsignedVarint(max_size) =>
                    Self::send_unsigned_varint_payload(substream, bytes, max_size).await,
            },
        }
    }
}

impl tokio::io::AsyncRead for Substream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        poll_read!(&mut self.substream, cx, buf)
    }
}

impl tokio::io::AsyncWrite for Substream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<Result<usize, std::io::Error>> {
        poll_write!(&mut self.substream, cx, buf)
    }

    fn poll_flush(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        poll_flush!(&mut self.substream, cx)
    }

    fn poll_shutdown(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), std::io::Error>> {
        poll_shutdown!(&mut self.substream, cx)
    }
}

enum ReadError {
    Overflow,
    NotEnoughBytes,
    DecodeError,
}

// Return the payload size and the number of bytes it took to encode it
fn read_payload_size(buffer: &[u8]) -> Result<(usize, usize), ReadError> {
    let max_len = encode::usize_buffer().len();

    for i in 0..std::cmp::min(buffer.len(), max_len) {
        if decode::is_last(buffer[i]) {
            match decode::usize(&buffer[..=i]) {
                Err(_) => return Err(ReadError::DecodeError),
                Ok(size) => return Ok((size.0, i + 1)),
            }
        }
    }

    match buffer.len() < max_len {
        true => Err(ReadError::NotEnoughBytes),
        false => Err(ReadError::Overflow),
    }
}

impl Stream for Substream {
    type Item = Result<BytesMut, SubstreamError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = Pin::into_inner(self);

        // `MockSubstream` implements `Stream` so calls to `poll_next()` must be delegated
        delegate_poll_next!(&mut this.substream, cx);

        loop {
            match this.codec {
                ProtocolCodec::Identity(payload_size) => {
                    let mut read_buf =
                        ReadBuf::new(&mut this.read_buffer[this.offset..payload_size]);

                    match futures::ready!(poll_read!(&mut this.substream, cx, &mut read_buf)) {
                        Ok(_) => {
                            let nread = read_buf.filled().len();
                            if nread == 0 {
                                tracing::trace!(
                                    target: LOG_TARGET,
                                    peer = ?this.peer,
                                    "read zero bytes, substream closed"
                                );
                                return Poll::Ready(None);
                            }

                            this.offset += nread;
                            if this.offset == payload_size {
                                let payload = std::mem::replace(
                                    &mut this.read_buffer,
                                    BytesMut::zeroed(payload_size),
                                );
                                this.offset = 0usize;

                                return Poll::Ready(Some(Ok(payload)));
                            }
                        }
                        Err(error) => return Poll::Ready(Some(Err(error.into()))),
                    }
                }
                ProtocolCodec::UnsignedVarint(max_size) => return this.poll_message(max_size, cx),
                ProtocolCodec::Unspecified => panic!("codec is unspecified"),
            }
        }
    }
}

// TODO: https://github.com/paritytech/litep2p/issues/341 this code can definitely be optimized
impl Sink<Bytes> for Substream {
    type Error = SubstreamError;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // `MockSubstream` implements `Sink` so calls to `poll_ready()` must be delegated
        delegate_poll_ready!(&mut self.substream, cx);

        if self.pending_out_bytes >= BACKPRESSURE_BOUNDARY {
            return Sink::poll_flush(self, cx);
        }

        Poll::Ready(Ok(()))
    }

    fn start_send(mut self: Pin<&mut Self>, item: Bytes) -> Result<(), Self::Error> {
        // `MockSubstream` implements `Sink` so calls to `start_send()` must be delegated
        delegate_start_send!(&mut self.substream, item);

        tracing::trace!(
            target: LOG_TARGET,
            peer = ?self.peer,
            substream_id = ?self.substream_id,
            data_len = item.len(),
            "Substream::start_send()",
        );

        match self.codec {
            ProtocolCodec::Identity(payload_size) => {
                if item.len() != payload_size {
                    return Err(SubstreamError::IoError(ErrorKind::PermissionDenied));
                }

                self.pending_out_bytes += item.len();
                self.pending_out_frames.push_back(item);
            }
            ProtocolCodec::UnsignedVarint(max_size) => {
                check_size!(max_size, item.len());

                let len = {
                    let mut buffer = unsigned_varint::encode::usize_buffer();
                    let len = unsigned_varint::encode::usize(item.len(), &mut buffer);
                    BytesMut::from(len)
                };

                self.pending_out_bytes += len.len() + item.len();
                self.pending_out_frames.push_back(len.freeze());
                if !item.is_empty() {
                    self.pending_out_frames.push_back(item);
                }
            }
            ProtocolCodec::Unspecified => panic!("codec is unspecified"),
        }

        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        // `MockSubstream` implements `Sink` so calls to `poll_flush()` must be delegated
        delegate_poll_flush!(&mut self.substream, cx);

        loop {
            let mut pending_frame = match self.pending_out_frame.take() {
                Some(frame) => frame,
                None => match self.pending_out_frames.pop_front() {
                    Some(frame) => frame,
                    None => break,
                },
            };

            match poll_write!(&mut self.substream, cx, &pending_frame) {
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error.into())),
                Poll::Pending => {
                    self.pending_out_frame = Some(pending_frame);
                    return Poll::Pending;
                }
                Poll::Ready(Ok(nwritten)) => {
                    pending_frame.advance(nwritten);
                    self.pending_out_bytes -= nwritten;

                    if !pending_frame.is_empty() {
                        self.pending_out_frame = Some(pending_frame);
                    }
                }
            }
        }

        poll_flush!(&mut self.substream, cx).map_err(From::from)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        poll_shutdown!(&mut self.substream, cx).map_err(From::from)
    }
}

/// Substream set key.
pub trait SubstreamSetKey: Hash + Unpin + fmt::Debug + PartialEq + Eq + Copy {}

impl<K: Hash + Unpin + fmt::Debug + PartialEq + Eq + Copy> SubstreamSetKey for K {}

/// Substream set.
// TODO: https://github.com/paritytech/litep2p/issues/342 remove this.
#[derive(Debug, Default)]
pub struct SubstreamSet<K, S>
where
    K: SubstreamSetKey,
    S: Stream<Item = Result<BytesMut, SubstreamError>> + Unpin,
{
    substreams: HashMap<K, S>,
}

impl<K, S> SubstreamSet<K, S>
where
    K: SubstreamSetKey,
    S: Stream<Item = Result<BytesMut, SubstreamError>> + Unpin,
{
    /// Create new [`SubstreamSet`].
    pub fn new() -> Self {
        Self {
            substreams: HashMap::new(),
        }
    }

    /// Add new substream to the set.
    pub fn insert(&mut self, key: K, substream: S) {
        match self.substreams.entry(key) {
            Entry::Vacant(entry) => {
                entry.insert(substream);
            }
            Entry::Occupied(_) => {
                tracing::error!(?key, "substream already exists");
                debug_assert!(false);
            }
        }
    }

    /// Remove substream from the set.
    pub fn remove(&mut self, key: &K) -> Option<S> {
        self.substreams.remove(key)
    }

    /// Get mutable reference to stored substream.
    #[cfg(test)]
    pub fn get_mut(&mut self, key: &K) -> Option<&mut S> {
        self.substreams.get_mut(key)
    }

    /// Get size of [`SubstreamSet`].
    pub fn len(&self) -> usize {
        self.substreams.len()
    }

    /// Check if [`SubstreamSet`] is empty.
    pub fn is_empty(&self) -> bool {
        self.substreams.is_empty()
    }
}

impl<K, S> Stream for SubstreamSet<K, S>
where
    K: SubstreamSetKey,
    S: Stream<Item = Result<BytesMut, SubstreamError>> + Unpin,
{
    type Item = (K, <S as Stream>::Item);

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let inner = Pin::into_inner(self);

        for (key, mut substream) in inner.substreams.iter_mut() {
            match Pin::new(&mut substream).poll_next(cx) {
                Poll::Pending => continue,
                Poll::Ready(Some(data)) => return Poll::Ready(Some((*key, data))),
                Poll::Ready(None) =>
                    return Poll::Ready(Some((*key, Err(SubstreamError::ConnectionClosed)))),
            }
        }

        Poll::Pending
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{mock::substream::MockSubstream, PeerId};
    use futures::{FutureExt, SinkExt, StreamExt};
    use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};

    /// A substream and the remote's end of it.
    pub(crate) async fn substream(
        codec: ProtocolCodec,
        direction: Direction,
    ) -> (Substream, crate::yamux::Stream) {
        use crate::yamux::{Config, Connection, Control, Mode};

        let (near, far) = tokio::io::duplex(1024);
        let (mut control, mut near) = Control::new(Connection::new(
            near.compat(),
            Config::default(),
            Mode::Client,
        ));
        let (far_control, mut far) = Control::new(Connection::new(
            far.compat(),
            Config::default(),
            Mode::Server,
        ));
        let near_control = control.clone();
        tokio::spawn(async move {
            let _control = near_control;
            while near.next().await.is_some() {}
        });

        let mut stream = control.open_stream().await.unwrap();
        futures::AsyncWriteExt::write_all(&mut stream, b"!").await.unwrap();
        let mut remote = far.next().await.unwrap().unwrap();
        tokio::spawn(async move {
            let _control = far_control;
            while far.next().await.is_some() {}
        });
        futures::AsyncReadExt::read_exact(&mut remote, &mut [0u8; 1]).await.unwrap();

        let substream = tcp::Substream::new(
            crate::multistream_select::Negotiated::completed(stream).compat(),
            crate::BandwidthSink::new(),
            crate::protocol::Permit::new(tokio::sync::mpsc::channel(1).0),
        );
        (
            Substream::new_tcp(
                PeerId::random(),
                SubstreamId::from(0usize),
                direction,
                substream,
                codec,
            ),
            remote,
        )
    }

    #[tokio::test]
    async fn payload_of_fixed_size_arrives_in_parts() {
        let codec = ProtocolCodec::Identity(2000);
        let (mut substream, mut remote) = substream(codec, Direction::Inbound).await;
        tokio::spawn(async move {
            for part in [[1u8; 1000], [2u8; 1000]] {
                futures::AsyncWriteExt::write_all(&mut remote, &part).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        });
        let payload = substream.next().await.unwrap().unwrap();
        assert_eq!(payload, [[1u8; 1000], [2u8; 1000]].concat());
    }

    #[tokio::test]
    async fn empty_message_is_its_length_alone() {
        let codec = ProtocolCodec::UnsignedVarint(None);
        let (mut substream, _remote) = substream(codec, Direction::Inbound).await;
        substream.feed(Bytes::new()).await.unwrap();
        assert_eq!(substream.pending_out_frames, [Bytes::from_static(&[0])]);
    }

    /// Send the length of a message and the first `part` bytes of it.
    async fn send_part(remote: &mut crate::yamux::Stream, size: usize, part: usize) {
        let mut buffer = encode::usize_buffer();
        let length = encode::usize(size, &mut buffer);
        futures::AsyncWriteExt::write_all(remote, length).await.unwrap();
        futures::AsyncWriteExt::write_all(remote, &vec![1; part]).await.unwrap();
    }

    async fn is_unfinished(substream: &mut Substream, secs: u64) -> bool {
        tokio::time::timeout(Duration::from_secs(secs), substream.next()).await.is_err()
    }

    #[tokio::test(start_paused = true)]
    async fn buffer_of_a_message_grows_as_it_arrives() {
        let codec = ProtocolCodec::UnsignedVarint(None);
        let (mut substream, mut remote) = substream(codec, Direction::Inbound).await;
        send_part(&mut remote, 16 << 20, 5000).await;

        assert!(is_unfinished(&mut substream, 1).await);
        assert!(matches!(
            &substream.incoming,
            Incoming::Message(message) if message.filled == 5000 && message.buffer.len() == 8192
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn large_inbound_messages_share_their_room() {
        let codec = ProtocolCodec::UnsignedVarint(None);
        let size = BACKPRESSURE_BOUNDARY + 2;
        let (mut answer, mut from_answer) =
            substream(codec, Direction::Outbound(SubstreamId::from(0usize))).await;
        let (mut request, mut from_request) = substream(codec, Direction::Inbound).await;
        send_part(&mut from_answer, size, size).await;
        send_part(&mut from_request, size, size).await;

        let room = ROOM.acquire_many(yamux::CONNECTION_WINDOW as u32).await.unwrap();
        assert_eq!(answer.next().await.unwrap().unwrap(), vec![1; size]);
        assert!(is_unfinished(&mut request, 60).await);
        drop(room);
        assert_eq!(request.next().await.unwrap().unwrap(), vec![1; size]);

        // an unfinished message keeps its room until others need it, what has arrived is read first
        send_part(&mut from_request, size, size - 1).await;
        assert!(is_unfinished(&mut request, 60).await);
        let others = tokio::spawn(ROOM.acquire_many(yamux::CONNECTION_WINDOW as u32));
        futures::AsyncWriteExt::write_all(&mut from_request, &[1]).await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(request.next().await.unwrap().unwrap(), vec![1; size]);
        drop(others.await.unwrap());

        send_part(&mut from_request, size, size - 1).await;
        assert!(is_unfinished(&mut request, 60).await);
        let others = tokio::spawn(ROOM.acquire_many(yamux::CONNECTION_WINDOW as u32));
        assert_eq!(
            request.next().await.unwrap(),
            Err(SubstreamError::ReadFailure(Some(SubstreamId::from(0usize))))
        );
        others.await.unwrap().unwrap();
        assert!(request.next().await.is_none());
    }

    #[tokio::test]
    async fn message_that_is_cut_off_is_dropped() {
        let codec = ProtocolCodec::UnsignedVarint(None);
        let (mut substream, mut remote) =
            substream(codec, Direction::Outbound(SubstreamId::from(0usize))).await;
        send_part(&mut remote, 16 << 20, 100_000).await;
        futures::AsyncWriteExt::close(&mut remote).await.unwrap();

        assert!(substream.next().await.is_none());
        assert!(matches!(substream.incoming, Incoming::Ended));
    }

    #[tokio::test]
    async fn messages_wait_for_a_remote_that_does_not_read() {
        let codec = ProtocolCodec::UnsignedVarint(None);
        let (mut substream, _remote) = substream(codec, Direction::Inbound).await;
        let message = Bytes::from(vec![0u8; BACKPRESSURE_BOUNDARY]);

        let mut accepted = 0;
        while tokio::time::timeout(
            std::time::Duration::from_millis(100),
            substream.feed(message.clone()),
        )
        .await
        .is_ok()
        {
            accepted += message.len();
            assert!(accepted <= 2 * crate::yamux::DEFAULT_CREDIT as usize);
        }
        assert!(SinkExt::flush(&mut substream).now_or_never().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn large_notifications_wait_at_boundary_when_room_is_full() {
        let size = BACKPRESSURE_BOUNDARY * 2;
        let codec = ProtocolCodec::UnsignedVarint(Some(size));
        let room = Arc::new(Semaphore::new(size));
        let (mut first, mut from_first) = substream(codec, Direction::Inbound).await;
        let (mut second, mut from_second) = substream(codec, Direction::Inbound).await;
        send_part(&mut from_first, size, size).await;
        send_part(&mut from_second, size, size).await;

        let (payload, held) = futures::future::poll_fn(|cx| first.poll_notification(&room, cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(payload.len(), size);
        assert_eq!(room.available_permits(), 0);

        let pending = tokio::time::timeout(
            Duration::from_secs(1),
            futures::future::poll_fn(|cx| second.poll_notification(&room, cx)),
        )
        .await;
        assert!(pending.is_err(), "second peer waits while notification room is full");
        assert!(matches!(
            &second.incoming,
            Incoming::Message(message) if message.buffer.len() == BACKPRESSURE_BOUNDARY
        ));

        drop((payload, held));
        let (payload, _held) = futures::future::poll_fn(|cx| second.poll_notification(&room, cx))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(payload.len(), size);
    }

    #[test]
    fn add_substream() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer = PeerId::random();
        let substream = MockSubstream::new();
        set.insert(peer, substream);

        let peer = PeerId::random();
        let substream = MockSubstream::new();
        set.insert(peer, substream);
    }

    #[test]
    #[should_panic]
    #[cfg(debug_assertions)]
    fn add_same_peer_twice() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer = PeerId::random();
        let substream1 = MockSubstream::new();
        let substream2 = MockSubstream::new();

        set.insert(peer, substream1);
        set.insert(peer, substream2);
    }

    #[test]
    fn remove_substream() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer1 = PeerId::random();
        let substream1 = MockSubstream::new();
        set.insert(peer1, substream1);

        let peer2 = PeerId::random();
        let substream2 = MockSubstream::new();
        set.insert(peer2, substream2);

        assert!(set.remove(&peer1).is_some());
        assert!(set.remove(&peer2).is_some());
        assert!(set.remove(&PeerId::random()).is_none());
    }

    #[tokio::test]
    async fn poll_data_from_substream() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer = PeerId::random();
        let mut substream = MockSubstream::new();
        substream
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"hello"[..])))));
        substream
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"world"[..])))));
        substream.expect_poll_next().returning(|_| Poll::Pending);
        set.insert(peer, substream);

        let value = set.next().await.unwrap();
        assert_eq!(value.0, peer);
        assert_eq!(value.1.unwrap(), BytesMut::from(&b"hello"[..]));

        let value = set.next().await.unwrap();
        assert_eq!(value.0, peer);
        assert_eq!(value.1.unwrap(), BytesMut::from(&b"world"[..]));

        assert!(futures::poll!(set.next()).is_pending());
    }

    #[tokio::test]
    async fn substream_closed() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer = PeerId::random();
        let mut substream = MockSubstream::new();
        substream
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"hello"[..])))));
        substream.expect_poll_next().times(1).return_once(|_| Poll::Ready(None));
        substream.expect_poll_next().returning(|_| Poll::Pending);
        set.insert(peer, substream);

        let value = set.next().await.unwrap();
        assert_eq!(value.0, peer);
        assert_eq!(value.1.unwrap(), BytesMut::from(&b"hello"[..]));

        match set.next().await {
            Some((exited_peer, Err(SubstreamError::ConnectionClosed))) => {
                assert_eq!(peer, exited_peer);
            }
            _ => panic!("inavlid event received"),
        }
    }

    #[tokio::test]
    async fn get_mut_substream() {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .try_init();

        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        let peer = PeerId::random();
        let mut substream = MockSubstream::new();
        substream
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"hello"[..])))));
        substream.expect_poll_ready().times(1).return_once(|_| Poll::Ready(Ok(())));
        substream.expect_start_send().times(1).return_once(|_| Ok(()));
        substream.expect_poll_flush().times(1).return_once(|_| Poll::Ready(Ok(())));
        substream
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"world"[..])))));
        substream.expect_poll_next().returning(|_| Poll::Pending);
        set.insert(peer, substream);

        let value = set.next().await.unwrap();
        assert_eq!(value.0, peer);
        assert_eq!(value.1.unwrap(), BytesMut::from(&b"hello"[..]));

        let substream = set.get_mut(&peer).unwrap();
        substream.send(vec![1, 2, 3, 4].into()).await.unwrap();

        let value = set.next().await.unwrap();
        assert_eq!(value.0, peer);
        assert_eq!(value.1.unwrap(), BytesMut::from(&b"world"[..]));

        // try to get non-existent substream
        assert!(set.get_mut(&PeerId::random()).is_none());
    }

    #[tokio::test]
    async fn poll_data_from_two_substreams() {
        let mut set = SubstreamSet::<PeerId, MockSubstream>::new();

        // prepare first substream
        let peer1 = PeerId::random();
        let mut substream1 = MockSubstream::new();
        substream1
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"hello"[..])))));
        substream1
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"world"[..])))));
        substream1.expect_poll_next().returning(|_| Poll::Pending);
        set.insert(peer1, substream1);

        // prepare second substream
        let peer2 = PeerId::random();
        let mut substream2 = MockSubstream::new();
        substream2
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"siip"[..])))));
        substream2
            .expect_poll_next()
            .times(1)
            .return_once(|_| Poll::Ready(Some(Ok(BytesMut::from(&b"huup"[..])))));
        substream2.expect_poll_next().returning(|_| Poll::Pending);
        set.insert(peer2, substream2);

        let expected: Vec<Vec<(PeerId, BytesMut)>> = vec![
            vec![
                (peer1, BytesMut::from(&b"hello"[..])),
                (peer1, BytesMut::from(&b"world"[..])),
                (peer2, BytesMut::from(&b"siip"[..])),
                (peer2, BytesMut::from(&b"huup"[..])),
            ],
            vec![
                (peer1, BytesMut::from(&b"hello"[..])),
                (peer2, BytesMut::from(&b"siip"[..])),
                (peer1, BytesMut::from(&b"world"[..])),
                (peer2, BytesMut::from(&b"huup"[..])),
            ],
            vec![
                (peer2, BytesMut::from(&b"siip"[..])),
                (peer2, BytesMut::from(&b"huup"[..])),
                (peer1, BytesMut::from(&b"hello"[..])),
                (peer1, BytesMut::from(&b"world"[..])),
            ],
            vec![
                (peer1, BytesMut::from(&b"hello"[..])),
                (peer2, BytesMut::from(&b"siip"[..])),
                (peer2, BytesMut::from(&b"huup"[..])),
                (peer1, BytesMut::from(&b"world"[..])),
            ],
        ];

        // poll values
        let mut values = Vec::new();

        for _ in 0..4 {
            let value = set.next().await.unwrap();
            values.push((value.0, value.1.unwrap()));
        }

        let mut correct_found = false;

        for set in expected {
            if values == set {
                correct_found = true;
                break;
            }
        }

        if !correct_found {
            panic!("invalid set generated");
        }

        // rest of the calls return `Poll::Pending`
        for _ in 0..10 {
            assert!(futures::poll!(set.next()).is_pending());
        }
    }
}
