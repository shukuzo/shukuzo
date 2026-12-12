//! What an accepted JSON-RPC, Flight or Prometheus socket holds for its life.
//!
//! A socket holds one of its listener's connections and a place in its address's share, both taken
//! at accept, and its input deadline. A socket refused beyond its address's whole share holds a
//! place in its listener's refusal pool instead, which bounds how many are open. Any other
//! unadmitted socket is never read or served.
//! HTTP starts a new input wait after each response's output;
//! Flight's first complete message or completed response ends its input deadline.

use core::net::IpAddr;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Maximum wait for a complete request, starting again after each HTTP response's output.
pub const FIRST_REQUEST: Duration = Duration::from_secs(10);
/// A Flight connection or a WebSocket session is pinged at this interval, so a vanished client
/// releases its socket's places: Flight's when a ping is unanswered for `KEEPALIVE_TIMEOUT`, a
/// WebSocket's under the SDK's inactivity rule.
pub(crate) const KEEPALIVE: Duration = Duration::from_secs(30);
/// Maximum wait for a keepalive pong, or for pending output to drain a byte.
pub(crate) const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// One listener's sockets: at most `limit` open, at most `share` of them from one address, with
/// input waits bounded by `timeout`.
pub(crate) struct Sockets {
    permits: Arc<Semaphore>,
    peers: Peers,
    share: usize,
    timeout: Duration,
}

/// The open sockets of each peer address, an IPv4-mapped IPv6 address counted as its IPv4
/// address.
type Peers = Arc<Mutex<HashMap<IpAddr, usize, shukuzo_store::SeedableRandomState>>>;

impl Sockets {
    pub(crate) fn new(
        limit: usize,
        share: usize,
        timeout: Duration,
        hasher: shukuzo_store::SeedableRandomState,
    ) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(limit)),
            peers: Arc::new(Mutex::new(HashMap::with_hasher(hasher))),
            share,
            timeout,
        }
    }

    /// The places of a socket accepted from `address`, unless the listener's limit or the
    /// address's share is full; its first-request deadline runs from now.
    pub(crate) fn admit(&self, address: &IpAddr) -> Option<Socket> {
        // reason: a dual-stack listener reports an IPv4 client as `::ffff:a.b.c.d`, the same
        // address as `a.b.c.d` on an IPv4 listener.
        let address = address.to_canonical();
        // reason: the semaphore is never closed, so a refusal is the listener's limit, full.
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else { return None };
        let share = {
            let mut held = self.peers.lock();
            match held.entry(address) {
                Entry::Occupied(mut entry) => {
                    if *entry.get() == self.share {
                        return None;
                    }
                    *entry.get_mut() += 1;
                }
                Entry::Vacant(entry) => {
                    if self.share == 0 {
                        return None;
                    }
                    let _ = entry.insert(1);
                }
            }
            Share { address, peers: Arc::clone(&self.peers) }
        };
        Some(self.socket(Some(share), permit))
    }

    /// A socket accepted from `address` while the address holds its whole share, holding one of
    /// `places` instead of a listener place or a place in the share, unless every one is taken; its
    /// first-request deadline runs from now.
    pub(crate) fn refusal(&self, address: &IpAddr, places: &Arc<Semaphore>) -> Option<Socket> {
        if self.peers.lock().get(&address.to_canonical()) != Some(&self.share) {
            return None;
        }
        // reason: `places` is never closed, so a refusal is every place, taken.
        let permit = Arc::clone(places).try_acquire_owned().ok()?;
        Some(self.socket(None, permit))
    }

    fn socket(&self, share: Option<Share>, permit: OwnedSemaphorePermit) -> Socket {
        Socket {
            deadline: Some(Box::pin(tokio::time::sleep(self.timeout))),
            timeout: self.timeout,
            _share: share,
            _permit: permit,
        }
    }

    /// Ready once the listener has a free place.
    pub(crate) async fn freed(&self) {
        // reason: the semaphore is never closed, so the acquisition waits for a free place.
        drop(self.permits.acquire().await);
    }
}

/// One accepted socket's places, released when it drops, and its current input deadline.
pub(crate) struct Socket {
    /// Cleared by a complete request, armed when HTTP starts waiting for another one.
    deadline: Option<Pin<Box<tokio::time::Sleep>>>,
    timeout: Duration,
    /// Dropped before `_permit`, so a returned place finds its address's count settled; none for
    /// a refusal.
    _share: Option<Share>,
    /// A listener place, or a refusal place.
    _permit: OwnedSemaphorePermit,
}

impl Socket {
    pub(crate) fn is_waiting(&self) -> bool {
        self.deadline.is_some()
    }

    /// A complete request ends the socket's input wait.
    pub(crate) fn requested(&mut self) {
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
    pub(crate) async fn expired(&mut self) {
        core::future::poll_fn(|context| self.poll_expired(context)).await;
    }
}

/// One socket's place in its address's share.
#[clippy::has_significant_drop]
struct Share {
    address: IpAddr,
    peers: Peers,
}

impl Drop for Share {
    fn drop(&mut self) {
        let mut held = self.peers.lock();
        if let Some(count) = held.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                let _ = held.remove(&self.address);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::sockets::{FIRST_REQUEST, Sockets};
    use core::net::{IpAddr, Ipv4Addr};
    use std::sync::Arc;
    use tokio::sync::Semaphore;

    impl Sockets {
        pub(crate) fn permits(&self) -> Arc<Semaphore> {
            Arc::clone(&self.permits)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_input_keeps_one_deadline() {
        let sockets =
            Sockets::new(1, 1, FIRST_REQUEST, shukuzo_store::SeedableRandomState::fixed());
        let mut socket = sockets.admit(&IpAddr::V4(Ipv4Addr::LOCALHOST)).unwrap();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(FIRST_REQUEST / 2).await;
        socket.waiting();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(FIRST_REQUEST / 2).await;
        assert!(futures::poll!(Box::pin(socket.expired())).is_ready());
        socket.requested();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        socket.waiting();
        assert!(futures::poll!(Box::pin(socket.expired())).is_pending());
        tokio::time::advance(FIRST_REQUEST).await;
        assert!(futures::poll!(Box::pin(socket.expired())).is_ready());
    }
}
