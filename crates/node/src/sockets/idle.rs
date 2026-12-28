//! Idle HTTP and Flight SQL connections, each marked with the order in which it began to wait.

use core::net::{IpAddr, SocketAddr};
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use shukuzo_store::SeedableRandomState;
use tokio::net::TcpStream;
use tokio::sync::oneshot;

/// Minimum retained capacity before shrinking the peer map.
const MIN_CAPACITY: usize = 16;

/// Idle connections tracked in global and per-peer FIFO order.
pub(crate) struct Idle {
    connections: Arc<Mutex<Waits>>,
}

struct Waits {
    next: u64,
    global: BTreeMap<u64, Arc<Entry>>,
    flight: BTreeSet<u64>,
    peers: HashMap<IpAddr, BTreeSet<u64>, SeedableRandomState>,
}

impl Waits {
    fn new(hasher: SeedableRandomState) -> Self {
        Self {
            next: 0,
            global: BTreeMap::new(),
            flight: BTreeSet::new(),
            peers: HashMap::with_hasher(hasher),
        }
    }

    fn insert(&mut self, entry: &Arc<Entry>) -> u64 {
        let mark = self.next;
        self.next += 1;
        let _ = self.global.insert(mark, Arc::clone(entry));
        if entry.kind == Kind::Flight {
            let _ = self.flight.insert(mark);
        }
        let _ = self.peers.entry(entry.address).or_insert(BTreeSet::new()).insert(mark);
        mark
    }

    fn remove(&mut self, mark: u64) -> Option<Arc<Entry>> {
        let entry = self.global.remove(&mark)?;
        if entry.kind == Kind::Flight {
            let _ = self.flight.remove(&mark);
        }
        let empty = match self.peers.get_mut(&entry.address) {
            Some(marks) => {
                let _ = marks.remove(&mark);
                marks.is_empty()
            }
            None => false,
        };
        if empty {
            let _ = self.peers.remove(&entry.address);
            if self.peers.capacity() > 4 * self.peers.len().max(MIN_CAPACITY) {
                self.peers.shrink_to_fit();
            }
        }
        Some(entry)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Http,
    Flight,
}

enum Release {
    Live(Option<oneshot::Sender<()>>),
    Dropped,
}

/// Shared wake handle for a registered connection; `chosen` lets a pending poll observe eviction
/// without locking `Waits`.
#[expect(
    clippy::disallowed_types,
    reason = "the acceptor marks an evicted connection for lock-free poll checks"
)]
struct Entry {
    chosen: AtomicBool,
    waker: AtomicWaker,
    /// The connection's peer, canonical, so an arrival can replace one of its own first.
    address: IpAddr,
    /// Whether this connection is HTTP or Flight SQL.
    kind: Kind,
    /// Closed when the owning [`Registered`] drops after releasing its connection state.
    release: Mutex<Release>,
}

/// Resolves once an evicted idle Flight connection has dropped its HTTP/2 state and charges.
pub struct Released(oneshot::Receiver<()>);

impl Released {
    /// Waits for the evicted connection to release its state.
    pub async fn wait(self) {
        // reason: the sender drops once the evicted connection has released its state.
        self.0.await.unwrap_or(());
    }
}

impl Idle {
    /// Creates an empty idle tracker with a seeded peer-map hasher.
    pub(crate) fn new(hasher: SeedableRandomState) -> Self {
        Self { connections: Arc::new(Mutex::new(Waits::new(hasher))) }
    }

    /// Prefer the oldest wait from this peer, then the oldest across all peers.
    pub(crate) fn close_oldest(&self, address: &IpAddr) -> bool {
        let chosen = {
            let mut waits = self.connections.lock();
            let mark = match waits.peers.get(address).and_then(BTreeSet::first).copied() {
                Some(mark) => mark,
                None => match waits.global.first_key_value() {
                    Some((&mark, _)) => mark,
                    None => return false,
                },
            };
            let entry = waits.remove(mark).expect("selected mark is present in global");
            // reason: release pairs with acquire in `chosen()` after the waker is registered.
            entry.chosen.store(true, Ordering::Release);
            entry
        };
        chosen.waker.wake();
        true
    }

    /// Closes the oldest idle Flight connection (preferring `address` first), skipping non-Flight
    /// connections, and returns a handle that resolves once its state has dropped.
    pub(crate) fn close_oldest_flight(&self, address: &IpAddr) -> Option<Released> {
        let (chosen, released) = {
            let mut waits = self.connections.lock();
            let peer_mark = waits.peers.get(address).and_then(|marks| {
                marks
                    .iter()
                    .find(|mark| {
                        waits.global.get(mark).is_some_and(|entry| entry.kind == Kind::Flight)
                    })
                    .copied()
            });
            let mark = match peer_mark {
                Some(mark) => mark,
                None => *waits.flight.first()?,
            };
            let entry = waits.remove(mark).expect("selected flight mark is present in global");
            // reason: release pairs with acquire in `chosen()` after the waker is registered.
            entry.chosen.store(true, Ordering::Release);
            let (tx, rx) = oneshot::channel();
            if let Release::Live(slot) = &mut *entry.release.lock() {
                *slot = Some(tx);
            }
            (entry, Released(rx))
        };
        chosen.waker.wake();
        Some(released)
    }

    pub(crate) fn register(&self, address: &IpAddr) -> Registered {
        self.register_kind(address, Kind::Http)
    }

    pub(crate) fn register_flight(&self, address: &IpAddr) -> Registered {
        self.register_kind(address, Kind::Flight)
    }

    #[expect(
        clippy::disallowed_types,
        reason = "the acceptor marks an evicted connection for lock-free poll checks"
    )]
    fn register_kind(&self, address: &IpAddr, kind: Kind) -> Registered {
        let entry = Arc::new(Entry {
            chosen: AtomicBool::new(false),
            waker: AtomicWaker::new(),
            address: *address,
            kind,
            release: Mutex::new(Release::Live(None)),
        });
        Registered { entry, mark: Mutex::new(None), connections: Arc::clone(&self.connections) }
    }
}

/// A connection keeps its wake entry across idle waits and removes any active wait on drop.
#[clippy::has_significant_drop]
pub struct Registered {
    entry: Arc<Entry>,
    mark: Mutex<Option<u64>>,
    connections: Arc<Mutex<Waits>>,
}

impl Registered {
    /// Whether this connection is currently parked as idle.
    pub fn is_parked(&self) -> bool {
        self.mark.lock().is_some()
    }

    /// Whether the acceptor has chosen this connection for eviction.
    pub fn chosen(&self) -> bool {
        // reason: acquire pairs with release in `close_oldest` and `close_oldest_flight`.
        self.entry.chosen.load(Ordering::Acquire)
    }

    /// Ends once the acceptor has chosen this connection.
    pub async fn replaced(&self) {
        core::future::poll_fn(|cx| {
            self.entry.waker.register(cx.waker());
            if self.chosen() { Poll::Ready(()) } else { Poll::Pending }
        })
        .await;
    }

    /// Starts an idle wait.
    pub fn park(&self) {
        let mut slot = self.mark.lock();
        let mut waits = self.connections.lock();
        if let Some(previous) = slot.take() {
            let _ = waits.remove(previous);
        }
        // reason: the eviction flag resets under the same mutex `close_oldest` takes.
        self.entry.chosen.store(false, Ordering::Relaxed);
        *slot = Some(waits.insert(&self.entry));
    }

    /// Takes the wait back for the connection: false if the acceptor took it first or it was not
    /// parked.
    pub fn resume(&self) -> bool {
        let Some(mark) = self.mark.lock().take() else { return false };
        self.connections.lock().remove(mark).is_some()
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        if let Some(mark) = self.mark.get_mut().take() {
            let _ = self.connections.lock().remove(mark);
        }
        *self.entry.release.lock() = Release::Dropped;
    }
}

/// A connection's idle registration, made on its first idle wait. A wait left unfinished stays
/// registered until the next poll, eviction, or drop.
#[derive(Default)]
pub(crate) struct Parking {
    registered: Option<Registered>,
}

impl Parking {
    /// Whether this connection was chosen for idle eviction by the acceptor.
    pub(crate) fn evicted(&self) -> bool {
        self.registered.as_ref().is_some_and(Registered::chosen)
    }

    /// Waits for input, marked idle meanwhile: false once the acceptor has chosen this connection,
    /// even if input arrived at the same time.
    pub(crate) fn poll_ready(
        &mut self,
        idle: &Idle,
        peer: &SocketAddr,
        stream: &TcpStream,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<bool>> {
        if let Some(registered) = self.registered.as_ref()
            && registered.is_parked()
        {
            let Poll::Ready(result) = stream.poll_read_ready(cx) else {
                registered.entry.waker.register(cx.waker());
                return if registered.chosen() { Poll::Ready(Ok(false)) } else { Poll::Pending };
            };
            let resumed = registered.resume();
            return Poll::Ready(result.map(|()| resumed));
        }
        // Fast path: already-readable keep-alive sockets avoid the idle mutex altogether.
        if let Poll::Ready(result) = stream.poll_read_ready(cx) {
            return Poll::Ready(result.map(|()| true));
        }
        let registered =
            self.registered.get_or_insert_with(|| idle.register(&peer.ip().to_canonical()));
        registered.entry.waker.register(cx.waker());
        registered.park();
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use core::net::{IpAddr, Ipv4Addr};
    use core::task::{Context, Poll, Waker};

    use shukuzo_store::SeedableRandomState;
    use tokio::io::AsyncWriteExt as _;

    use crate::sockets::idle::{Idle, Parking};

    const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn idle() -> Idle {
        Idle::new(SeedableRandomState::fixed())
    }

    /// The connection takes its wait back first, then a later wait is claimed first; neither side
    /// can claim a wait already settled.
    #[test]
    fn the_mark_exchange_decides_in_either_order() {
        let idle = idle();
        let registered = idle.register(&LOCAL);
        registered.park();
        assert!(registered.resume());
        assert!(!registered.resume());
        assert!(!idle.close_oldest(&LOCAL));
        registered.park();
        assert!(idle.close_oldest(&LOCAL));
        assert!(registered.chosen());
        assert!(!registered.resume());
        assert!(!idle.close_oldest(&LOCAL));
    }

    const OTHER: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    const THIRD: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));

    /// An arrival chooses the longest-waiting connection of its own address even when another
    /// address has waited longer, and the longest-waiting of any address when none of its own
    /// waits.
    #[test]
    fn an_arrival_chooses_its_own_address_first() {
        let idle = idle();
        let other = idle.register(&OTHER);
        let older = idle.register(&LOCAL);
        let newer = idle.register(&LOCAL);
        other.park();
        older.park();
        newer.park();
        assert!(idle.close_oldest(&LOCAL));
        assert!(older.chosen());
        assert!(!other.chosen());
        assert!(!newer.chosen());
        assert!(idle.close_oldest(&THIRD));
        assert!(other.chosen());
        assert!(!newer.chosen());
    }

    #[test]
    fn churn_behind_an_idle_peer_keeps_both_queues_bounded() {
        let idle = idle();
        let oldest = idle.register(&LOCAL);
        oldest.park();
        let busy = idle.register(&LOCAL);
        for _ in 0..1000 {
            busy.park();
            assert!(busy.resume());
            let gone = idle.register(&OTHER);
            gone.park();
        }
        {
            let waits = idle.connections.lock();
            assert_eq!(waits.peers.len(), 1);
            assert_eq!(waits.global.len(), 1);
        }
        assert!(idle.close_oldest(&THIRD));
        assert!(oldest.chosen());
        let waits = idle.connections.lock();
        assert!(waits.global.is_empty());
        assert!(waits.peers.is_empty());
    }

    /// A chosen connection whose input is already readable takes the ready branch, loses the
    /// exchange and ends without reading the input.
    #[tokio::test]
    async fn a_chosen_connection_with_readable_input_reads_nothing() {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mut client =
            tokio::net::TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (server, peer) = listener.accept().await.unwrap();
        let idle = idle();
        let mut parking = Parking::default();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(parking.poll_ready(&idle, &peer, &server, &mut cx).is_pending());
        client.write_all(b"x").await.unwrap();
        server.readable().await.unwrap();
        assert!(idle.close_oldest(&peer.ip()));
        assert!(matches!(
            parking.poll_ready(&idle, &peer, &server, &mut cx),
            Poll::Ready(Ok(false))
        ));
        assert_eq!(server.try_read(&mut [0; 2]).unwrap(), 1);
    }

    #[tokio::test]
    async fn close_oldest_flight_skips_http_and_resolves_on_drop() {
        let idle = idle();
        let http = idle.register(&LOCAL);
        let flight = idle.register_flight(&OTHER);
        http.park();
        flight.park();
        let released = idle.close_oldest_flight(&LOCAL).unwrap();
        assert!(!http.chosen());
        assert!(flight.chosen());
        assert!(idle.close_oldest_flight(&LOCAL).is_none());
        let mut wait = Box::pin(released.wait());
        assert!(futures::poll!(&mut wait).is_pending());
        drop(flight);
        assert!(futures::poll!(&mut wait).is_ready());
    }
}
