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

use crate::{
    protocol::notification::{handle::NotificationEventHandle, types::ReceivedNotification},
    substream::Substream,
    PeerId,
};

use bytes::BytesMut;
use futures::{FutureExt, SinkExt, Stream, StreamExt};
use tokio::sync::{
    mpsc::{Receiver, Sender},
    oneshot, OwnedSemaphorePermit, Semaphore,
};
use tokio_util::sync::PollSender;

use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

/// Logging target for the file.
const LOG_TARGET: &str = "litep2p::notification::connection";

/// Bidirectional substream pair representing a connection to a remote peer.
pub(crate) struct Connection {
    /// Remote peer ID.
    peer: PeerId,

    /// Inbound substreams for receiving notifications.
    inbound: Substream,

    /// Outbound substream for sending notifications.
    outbound: Substream,

    /// Handle for sending notification events to user.
    event_handle: NotificationEventHandle,

    /// TX channel used to notify [`NotificationProtocol`](super::NotificationProtocol)
    /// that the connection has been closed.
    conn_closed_tx: Sender<PeerId>,

    /// TX channel for sending notifications.
    notif_tx: PollSender<ReceivedNotification>,

    /// Room in that channel, which the connections of the protocol share.
    notif_room: Arc<Semaphore>,

    /// Receiver for asynchronously sent notifications.
    async_rx: Receiver<Vec<u8>>,

    /// Receiver for synchronously sent notifications.
    sync_rx: Receiver<Vec<u8>>,

    /// Oneshot receiver used by [`NotificationProtocol`](super::NotificationProtocol)
    /// to signal that local node wishes the close the connection.
    rx: oneshot::Receiver<()>,

    /// Next notification to send, if any.
    next_notification: Option<Vec<u8>>,
}

/// Notify [`NotificationProtocol`](super::NotificationProtocol) that the connection was closed.
#[derive(Debug)]
pub enum NotifyProtocol {
    /// Notify the protocol handler.
    Yes,

    /// Do not notify protocol handler.
    No,
}

impl Connection {
    /// Create new [`Connection`].
    pub(crate) fn new(
        peer: PeerId,
        inbound: Substream,
        outbound: Substream,
        event_handle: NotificationEventHandle,
        conn_closed_tx: Sender<PeerId>,
        notif_tx: Sender<ReceivedNotification>,
        notif_room: Arc<Semaphore>,
        async_rx: Receiver<Vec<u8>>,
        sync_rx: Receiver<Vec<u8>>,
    ) -> (Self, oneshot::Sender<()>) {
        let (tx, rx) = oneshot::channel();

        (
            Self {
                rx,
                peer,
                sync_rx,
                async_rx,
                inbound,
                outbound,
                event_handle,
                conn_closed_tx,
                next_notification: None,
                notif_tx: PollSender::new(notif_tx),
                notif_room,
            },
            tx,
        )
    }

    /// Connection closed, clean up state.
    ///
    /// If [`NotificationProtocol`](super::NotificationProtocol) was the one that initiated
    /// shut down, it's not notified of connection getting closed.
    async fn close_connection(self, notify_protocol: NotifyProtocol) {
        tracing::trace!(
            target: LOG_TARGET,
            peer = ?self.peer,
            ?notify_protocol,
            "close notification protocol",
        );

        // Closing waits for the peer, and others need the room in the channel meanwhile.
        drop((self.notif_tx, self.notif_room));

        let _ = self.inbound.close().await;
        let _ = self.outbound.close().await;

        if std::matches!(notify_protocol, NotifyProtocol::Yes) {
            let _ = self.conn_closed_tx.send(self.peer).await;
        }

        self.event_handle.report_notification_stream_closed(self.peer).await;
    }

    pub async fn start(mut self) {
        tracing::debug!(
            target: LOG_TARGET,
            peer = ?self.peer,
            "start connection event loop",
        );

        loop {
            match self.next().await {
                None
                | Some(ConnectionEvent::CloseConnection {
                    notify: NotifyProtocol::Yes,
                }) => return self.close_connection(NotifyProtocol::Yes).await,
                Some(ConnectionEvent::CloseConnection {
                    notify: NotifyProtocol::No,
                }) => return self.close_connection(NotifyProtocol::No).await,
                Some(ConnectionEvent::NotificationReceived { notification, room }) => {
                    if let Err(_) = self.notif_tx.send_item((self.peer, notification, room)) {
                        return self.close_connection(NotifyProtocol::Yes).await;
                    }
                }
            }
        }
    }
}

/// Connection events.
pub enum ConnectionEvent {
    /// Close connection.
    ///
    /// If `NotificationProtocol` requested [`Connection`] to be closed, it doesn't need to be
    /// notified. If, on the other hand, connection closes because it encountered an error or one
    /// of the substreams was closed, `NotificationProtocol` must be informed so it can inform the
    /// user.
    CloseConnection {
        /// Whether to notify `NotificationProtocol` or not.
        notify: NotifyProtocol,
    },

    /// Notification read from the inbound substream.
    ///
    /// NOTE: [`Connection`] uses `PollSender::send_item()` to send the notification to user.
    /// `PollSender::poll_reserve()` must be called before calling `PollSender::send_item()` or it
    /// will panic. `PollSender::poll_reserve()` is called in the `Stream` implementation below
    /// before polling the inbound substream to ensure the channel has capacity to receive a
    /// notification.
    NotificationReceived {
        /// Notification.
        notification: BytesMut,

        /// Its room in the channel.
        room: OwnedSemaphorePermit,
    },
}

impl Stream for Connection {
    type Item = ConnectionEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = Pin::into_inner(self);

        if let Poll::Ready(_) = this.rx.poll_unpin(cx) {
            return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                notify: NotifyProtocol::No,
            }));
        }

        loop {
            let notification = match this.next_notification.take() {
                Some(notification) => Some(notification),
                None => {
                    let future = async {
                        tokio::select! {
                            notification = this.async_rx.recv() => notification,
                            notification = this.sync_rx.recv() => notification,
                        }
                    };
                    futures::pin_mut!(future);

                    match future.poll_unpin(cx) {
                        Poll::Pending => None,
                        Poll::Ready(None) =>
                            return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                                notify: NotifyProtocol::Yes,
                            })),
                        Poll::Ready(Some(notification)) => Some(notification),
                    }
                }
            };

            let Some(notification) = notification else {
                break;
            };

            match this.outbound.poll_ready_unpin(cx) {
                Poll::Ready(Ok(())) => {}
                Poll::Pending => {
                    this.next_notification = Some(notification);
                    break;
                }
                Poll::Ready(Err(_)) =>
                    return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                        notify: NotifyProtocol::Yes,
                    })),
            }

            if let Err(_) = this.outbound.start_send_unpin(notification.into()) {
                return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                    notify: NotifyProtocol::Yes,
                }));
            }
        }

        match this.outbound.poll_flush_unpin(cx) {
            Poll::Ready(Err(_)) =>
                return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                    notify: NotifyProtocol::Yes,
                })),
            Poll::Ready(Ok(())) | Poll::Pending => {}
        }

        if let Err(_) = futures::ready!(this.notif_tx.poll_reserve(cx)) {
            return Poll::Ready(Some(ConnectionEvent::CloseConnection {
                notify: NotifyProtocol::Yes,
            }));
        }

        match futures::ready!(this.inbound.poll_notification(&this.notif_room, cx)) {
            None | Some(Err(_)) => Poll::Ready(Some(ConnectionEvent::CloseConnection {
                notify: NotifyProtocol::Yes,
            })),
            Some(Ok((notification, room))) =>
                Poll::Ready(Some(ConnectionEvent::NotificationReceived { notification, room })),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{mock::substream::MockSubstream, types::SubstreamId};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };
    use tokio::sync::mpsc::channel;

    /// Start a connection on these substreams. It lives as long as what is returned.
    fn start(
        inbound: MockSubstream,
        outbound: MockSubstream,
        notif_tx: &Sender<ReceivedNotification>,
        notif_room: &Arc<Semaphore>,
    ) -> (oneshot::Sender<()>, impl Sized) {
        let peer = PeerId::random();
        let substream =
            |mock| Substream::new_mock(peer, SubstreamId::from(0usize), Box::new(mock));
        let (event_tx, event_rx) = channel(1);
        let (conn_closed_tx, conn_closed_rx) = channel(1);
        let (async_tx, async_rx) = channel(1);
        let (sync_tx, sync_rx) = channel(1);
        let (connection, shutdown) = Connection::new(
            peer,
            substream(inbound),
            substream(outbound),
            NotificationEventHandle::new(event_tx),
            conn_closed_tx,
            notif_tx.clone(),
            Arc::clone(notif_room),
            async_rx,
            sync_rx,
        );
        tokio::spawn(connection.start());

        (shutdown, (event_rx, conn_closed_rx, async_tx, sync_tx))
    }

    fn flushed() -> MockSubstream {
        let mut outbound = MockSubstream::new();
        outbound.expect_poll_flush().returning(|_| Poll::Ready(Ok(())));
        outbound
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_ahead_of_its_reader_is_not_read() {
        let read = Arc::new(AtomicUsize::new(0));
        let mut inbound = MockSubstream::new();
        inbound.expect_poll_next().returning({
            let read = Arc::clone(&read);
            move |_| {
                read.fetch_add(1, Ordering::Relaxed);
                Poll::Ready(Some(Ok(BytesMut::zeroed(400))))
            }
        });

        let (notif_tx, mut notif_rx) = channel(64);
        let _connection = start(inbound, flushed(), &notif_tx, &Arc::new(Semaphore::new(1000)));

        // Two fit, and the third is held until one of them is taken.
        for taken in 0..4 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(read.load(Ordering::Relaxed), taken + 3);
            assert_eq!(notif_rx.recv().await.unwrap().1.len(), 400);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_that_closes_leaves_its_place_to_others() {
        let (notif_tx, mut notif_rx) = channel(64);
        let notif_room = Arc::new(Semaphore::new(1000));

        // Two fit and the third waits, and the peer takes its time to close.
        let mut inbound = MockSubstream::new();
        inbound
            .expect_poll_next()
            .returning(|_| Poll::Ready(Some(Ok(BytesMut::zeroed(400)))));
        inbound.expect_poll_close().returning(|_| Poll::Pending);
        let (shutdown, _closing) = start(inbound, flushed(), &notif_tx, &notif_room);
        let _held = [notif_rx.recv().await.unwrap(), notif_rx.recv().await.unwrap()];

        let mut inbound = MockSubstream::new();
        inbound
            .expect_poll_next()
            .returning(|_| Poll::Ready(Some(Ok(BytesMut::zeroed(100)))));
        let _other = start(inbound, flushed(), &notif_tx, &notif_room);
        shutdown.send(()).unwrap();

        let received = tokio::time::timeout(Duration::from_secs(1), notif_rx.recv()).await;
        assert_eq!(received.expect("there is room").unwrap().1.len(), 100);
    }
}
