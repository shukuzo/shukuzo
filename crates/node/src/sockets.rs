//! What an accepted JSON-RPC, Flight or Prometheus socket holds for its life.
//!
//! A socket holds one of its listener's connections, taken at accept, and its input deadline. An
//! unadmitted socket is never read or served.
//! HTTP starts a new input wait after each response's output;
//! Flight's first complete message or completed response ends its input deadline.

use core::fmt;
use core::net::IpAddr;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use std::sync::Arc;

use shukuzo_store::SeedableRandomState;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub mod idle;

/// Maximum wait for a complete request, starting again after each HTTP response's output.
pub const FIRST_REQUEST: Duration = Duration::from_secs(10);
/// Interval between pings on a Flight connection or WebSocket session.
///
/// Flight releases the socket after `KEEPALIVE_TIMEOUT` without a pong. A WebSocket follows
/// the SDK's inactivity rule.
pub const KEEPALIVE: Duration = Duration::from_secs(30);
/// Maximum wait for a keepalive pong, or for pending output to drain a byte.
pub const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// One or more listeners' shared sockets: at most `limit` open, with input waits bounded by `timeout`,
/// and one shared idle-eviction table across JSON-RPC and Flight SQL listeners.
#[derive(Clone)]
pub struct Sockets {
    permits: Arc<Semaphore>,
    idle: Arc<idle::Idle>,
    evicting: Arc<tokio::sync::Mutex<()>>,
    limit: usize,
    timeout: Duration,
}

impl fmt::Debug for Sockets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sockets")
            .field("limit", &self.limit)
            .field("available", &self.permits.available_permits())
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Sockets {
    /// Allows up to `limit` sockets, each with an input wait of `timeout`.
    ///
    /// # Panics
    ///
    /// Panics if `limit` exceeds [`Semaphore::MAX_PERMITS`].
    pub fn new(limit: usize, timeout: Duration) -> Self {
        Self::seeded(limit, timeout, SeedableRandomState::fixed())
    }

    /// Creates a shared socket pool whose idle-eviction peer map uses `hasher`.
    ///
    /// # Panics
    ///
    /// Panics if `limit` exceeds [`Semaphore::MAX_PERMITS`].
    pub fn shared_seeded(
        limit: usize,
        timeout: Duration,
        hasher: SeedableRandomState,
    ) -> Arc<Self> {
        Arc::new(Self::seeded(limit, timeout, hasher))
    }

    /// Configured maximum number of simultaneously admitted sockets.
    pub const fn limit(&self) -> usize {
        self.limit
    }

    /// Number of currently free connection places.
    pub fn available(&self) -> usize {
        self.permits.available_permits()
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
        Some(self.wrap(permit))
    }

    /// Admits a socket immediately or evicts the oldest idle HTTP keep-alive connection (preferring
    /// `address` first) under a single eviction lock shared across JSON-RPC and Flight SQL.
    pub async fn admit_or_replace(&self, address: &IpAddr) -> Option<Socket> {
        if let Some(socket) = self.admit() {
            return Some(socket);
        }
        let _evicting_guard = self.evicting.lock().await;
        let acquire = Arc::clone(&self.permits).acquire_owned();
        tokio::pin!(acquire);
        let permit = match core::future::poll_fn(|cx| Poll::Ready(acquire.as_mut().poll(cx))).await
        {
            Poll::Ready(permit) => permit.ok()?,
            Poll::Pending => {
                if !self.idle.close_oldest(&address.to_canonical()) {
                    return match core::future::poll_fn(|cx| Poll::Ready(acquire.as_mut().poll(cx)))
                        .await
                    {
                        Poll::Ready(Ok(permit)) => Some(self.wrap(permit)),
                        Poll::Ready(Err(_)) | Poll::Pending => None,
                    };
                }
                acquire.await.ok()?
            }
        };
        Some(self.wrap(permit))
    }

    /// Closes the oldest idle Flight connection (one of `address` first), skipping non-Flight
    /// connections, and returns a handle that resolves once its state has dropped.
    pub fn close_oldest_flight(&self, address: &IpAddr) -> Option<idle::Released> {
        self.idle.close_oldest_flight(&address.to_canonical())
    }

    /// Registers a Flight connection of `address`, which an arrival can replace while it is parked.
    pub fn register(&self, address: &IpAddr) -> idle::Registered {
        self.idle.register_flight(&address.to_canonical())
    }

    pub(crate) fn idle(&self) -> &Arc<idle::Idle> {
        &self.idle
    }

    fn wrap(&self, permit: OwnedSemaphorePermit) -> Socket {
        Socket {
            deadline: Some(Box::pin(tokio::time::sleep(self.timeout))),
            timeout: self.timeout,
            permit,
        }
    }

    fn seeded(limit: usize, timeout: Duration, hasher: SeedableRandomState) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(limit)),
            idle: Arc::new(idle::Idle::new(hasher)),
            evicting: Arc::new(tokio::sync::Mutex::new(())),
            limit,
            timeout,
        }
    }
}

/// One accepted socket's place, released when it drops, and its current input deadline.
pub struct Socket {
    /// Cleared by a complete request, armed when HTTP starts waiting for another one.
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    timeout: Duration,
    #[expect(dead_code, reason = "dropping the permit returns the listener's place")]
    permit: OwnedSemaphorePermit,
}

impl Socket {
    pub(crate) fn is_waiting(&self) -> bool {
        self.deadline.is_some()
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
    pub(crate) fn poll_expired(&mut self, context: &mut Context<'_>) -> Poll<()> {
        match &mut self.deadline {
            Some(deadline) => deadline.as_mut().poll(context),
            None => Poll::Pending,
        }
    }

    /// `poll_expired` as a future.
    pub async fn expired(&mut self) {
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

        pub(crate) async fn freed(&self) {
            drop(self.permits.acquire().await);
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
