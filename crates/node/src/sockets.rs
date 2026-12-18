//! What an accepted JSON-RPC, Flight or Prometheus socket holds for its life.
//!
//! A socket holds one of its listener's connections, taken at accept, and its input deadline. An
//! unadmitted socket is never read or served.
//! HTTP starts a new input wait after each response's output;
//! Flight's first complete message or completed response ends its input deadline.

use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Maximum wait for a complete request, starting again after each HTTP response's output.
pub const FIRST_REQUEST: Duration = Duration::from_secs(10);
/// Interval between pings on a Flight connection or WebSocket session.
///
/// Flight releases the socket after `KEEPALIVE_TIMEOUT` without a pong. A WebSocket follows
/// the SDK's inactivity rule.
pub const KEEPALIVE: Duration = Duration::from_secs(30);
/// Maximum wait for a keepalive pong, or for pending output to drain a byte.
pub const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// One listener's sockets: at most `limit` open, with input waits bounded by `timeout`.
pub struct Sockets {
    permits: Arc<Semaphore>,
    timeout: Duration,
}

impl Sockets {
    /// Allows up to `limit` sockets, each with an input wait of `timeout`.
    ///
    /// # Panics
    ///
    /// Panics if `limit` exceeds [`Semaphore::MAX_PERMITS`].
    pub fn new(limit: usize, timeout: Duration) -> Self {
        Self { permits: Arc::new(Semaphore::new(limit)), timeout }
    }

    /// The place of an accepted socket, unless the listener's limit is full; its first-request
    /// deadline runs from now.
    ///
    /// # Panics
    ///
    /// Panics outside a Tokio runtime with time enabled.
    pub fn admit(&self) -> Option<Socket> {
        // reason: the semaphore is never closed, so a refusal is the listener's limit, full.
        let permit = Arc::clone(&self.permits).try_acquire_owned().ok()?;
        Some(Socket {
            deadline: Some(Box::pin(tokio::time::sleep(self.timeout))),
            timeout: self.timeout,
            permit: Some(permit),
        })
    }

    /// Ready once the listener has a free place.
    pub(crate) async fn freed(&self) {
        // reason: the semaphore is never closed, so the acquisition waits for a free place.
        drop(self.permits.acquire().await);
    }
}

/// One accepted socket's place, released when it drops, and its current input deadline.
pub struct Socket {
    /// Cleared by a complete request, armed when HTTP starts waiting for another one.
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    timeout: Duration,
    permit: Option<OwnedSemaphorePermit>,
}

impl Socket {
    pub(crate) fn is_waiting(&self) -> bool {
        self.deadline.is_some()
    }

    /// Returns the listener's place before the connection closes its stream.
    pub(crate) fn release(&mut self) {
        drop(self.permit.take());
    }

    /// A complete request ends the socket's input wait.
    pub fn requested(&mut self) {
        self.deadline = None;
    }

    /// Starts an input wait, preserving the original deadline while a request is incomplete.
    pub(crate) fn waiting(&mut self) {
        if self.deadline.is_none() {
            self.deadline = Some(Box::pin(tokio::time::sleep(self.timeout)));
        }
    }

    /// Starts an incomplete input's wait at its receiver's first observed byte, even when
    /// another branch is polled before the connection next registers the timer.
    pub(crate) fn waiting_since(&mut self, started: tokio::time::Instant) {
        if self.deadline.is_none() {
            self.deadline = Some(Box::pin(tokio::time::sleep_until(started + self.timeout)));
        }
    }

    /// Ready once the current input deadline passes; pending outside input waits.
    pub fn poll_expired(&mut self, context: &mut Context<'_>) -> Poll<()> {
        match &mut self.deadline {
            Some(deadline) => deadline.as_mut().poll(context),
            None => Poll::Pending,
        }
    }

    /// `poll_expired` as a future.
    pub(crate) async fn expired(&mut self) {
        core::future::poll_fn(|context| self.poll_expired(context)).await;
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::sync::Semaphore;

    use crate::sockets::Sockets;

    impl Sockets {
        pub(crate) fn permits(&self) -> Arc<Semaphore> {
            Arc::clone(&self.permits)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_input_keeps_one_deadline() {
        let sockets = Sockets::new(1, crate::sockets::FIRST_REQUEST);
        let mut socket = sockets.admit().unwrap();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(crate::sockets::FIRST_REQUEST / 2).await;
        socket.waiting();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(crate::sockets::FIRST_REQUEST / 2).await;
        assert!(futures::poll!(Box::pin(socket.expired())).is_ready());
        socket.requested();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        socket.waiting();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(crate::sockets::FIRST_REQUEST).await;
        assert!(futures::poll!(Box::pin(socket.expired())).is_ready());
    }
}
