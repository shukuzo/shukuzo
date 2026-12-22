//! Idle HTTP connections, each marked with the order in which it began to wait.

use core::net::{IpAddr, SocketAddr};
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use shukuzo_store::SeedableRandomState;
use tokio::net::TcpStream;

fn peek_socket(stream: &TcpStream, cx: &mut Context<'_>) -> Poll<std::io::Result<usize>> {
    let mut byte = [0];
    stream.poll_peek(cx, &mut tokio::io::ReadBuf::new(&mut byte))
}

/// Minimum retained capacity before shrinking the peer map.
const MIN_CAPACITY: usize = 16;

/// Idle HTTP connections tracked in global and per-peer FIFO order.
pub(crate) struct Idle {
    connections: Arc<Mutex<Waits>>,
}

struct Waits {
    next: u64,
    global: BTreeMap<u64, Arc<Entry>>,
    peers: HashMap<IpAddr, BTreeSet<u64>, SeedableRandomState>,
}

impl Waits {
    fn new(hasher: SeedableRandomState) -> Self {
        Self { next: 0, global: BTreeMap::new(), peers: HashMap::with_hasher(hasher) }
    }

    fn insert(&mut self, entry: &Arc<Entry>) -> u64 {
        let mark = self.next;
        self.next += 1;
        let _ = self.global.insert(mark, Arc::clone(entry));
        let _ = self.peers.entry(entry.address).or_insert(BTreeSet::new()).insert(mark);
        mark
    }

    fn remove(&mut self, mark: u64) -> Option<Arc<Entry>> {
        let entry = self.global.remove(&mark)?;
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

    #[expect(
        clippy::disallowed_types,
        reason = "the acceptor marks an evicted connection for lock-free poll checks"
    )]
    fn register(&self, address: &IpAddr) -> Registered {
        let entry = Arc::new(Entry {
            chosen: AtomicBool::new(false),
            waker: AtomicWaker::new(),
            address: *address,
        });
        Registered { entry, mark: None, connections: Arc::clone(&self.connections) }
    }
}

/// A connection keeps its wake entry across idle waits and removes any active wait on drop.
#[clippy::has_significant_drop]
struct Registered {
    entry: Arc<Entry>,
    mark: Option<u64>,
    connections: Arc<Mutex<Waits>>,
}

impl Registered {
    fn park(&mut self) {
        let mut waits = self.connections.lock();
        if let Some(previous) = self.mark.take() {
            let _ = waits.remove(previous);
        }
        // reason: the eviction flag resets under the same mutex `close_oldest` takes.
        self.entry.chosen.store(false, Ordering::Relaxed);
        self.mark = Some(waits.insert(&self.entry));
    }

    fn chosen(&self) -> bool {
        // reason: acquire pairs with release in `close_oldest`.
        self.entry.chosen.load(Ordering::Acquire)
    }

    /// Takes the wait back for the connection: false if the acceptor took it first.
    fn resume(&mut self) -> bool {
        let Some(mark) = self.mark.take() else { return false };
        self.connections.lock().remove(mark).is_some()
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        if let Some(mark) = self.mark.take() {
            let _ = self.connections.lock().remove(mark);
        }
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

    /// Polls for the first byte as `poll_peek` does, marked idle meanwhile: `Ok(0)` once the
    /// acceptor has chosen this connection, even if input arrived at the same time.
    pub(crate) fn poll_peek(
        &mut self,
        idle: &Idle,
        peer: &SocketAddr,
        stream: &TcpStream,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<usize>> {
        if let Some(registered) = self.registered.as_mut()
            && registered.mark.is_some()
        {
            let Poll::Ready(result) = peek_socket(stream, cx) else {
                registered.entry.waker.register(cx.waker());
                return if registered.chosen() { Poll::Ready(Ok(0)) } else { Poll::Pending };
            };
            return Poll::Ready(if registered.resume() { result } else { Ok(0) });
        }
        // Fast path: already-readable keep-alive sockets avoid the idle mutex altogether.
        if let Poll::Ready(result) = peek_socket(stream, cx) {
            return Poll::Ready(result);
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

    use crate::sockets::idle::{Idle, Parking, peek_socket};

    const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn idle() -> Idle {
        Idle::new(SeedableRandomState::fixed())
    }

    /// The connection takes its wait back first, then a later wait is claimed first; neither side
    /// can claim a wait already settled.
    #[test]
    fn the_mark_exchange_decides_in_either_order() {
        let idle = idle();
        let mut registered = idle.register(&LOCAL);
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
        let mut other = idle.register(&OTHER);
        let mut older = idle.register(&LOCAL);
        let mut newer = idle.register(&LOCAL);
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
        let mut oldest = idle.register(&LOCAL);
        oldest.park();
        let mut busy = idle.register(&LOCAL);
        for _ in 0..1000 {
            busy.park();
            assert!(busy.resume());
            let mut gone = idle.register(&OTHER);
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

    /// The connection and the acceptor race for the same wait. Exactly one wins, and a wait
    /// taken back by the connection is never chosen.
    #[test]
    #[expect(
        clippy::disallowed_types,
        reason = "the barrier starts both sides of the exchange together"
    )]
    fn the_mark_exchange_race_has_one_winner() {
        for _ in 0..2_000 {
            let idle = idle();
            let mut registered = idle.register(&LOCAL);
            registered.park();
            let start = std::sync::Barrier::new(2);
            let (resumed, chosen) = std::thread::scope(|scope| {
                let connection = std::thread::Builder::new()
                    .spawn_scoped(scope, || {
                        let _ = start.wait();
                        registered.resume()
                    })
                    .expect("the test starts a thread");
                let _ = start.wait();
                let chosen = idle.close_oldest(&LOCAL);
                (connection.join().expect("the connection side returns"), chosen)
            });
            assert_ne!(resumed, chosen);
            assert!(!idle.close_oldest(&LOCAL));
        }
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
        assert!(parking.poll_peek(&idle, &peer, &server, &mut cx).is_pending());
        client.write_all(b"x").await.unwrap();
        server.readable().await.unwrap();
        assert!(matches!(peek_socket(&server, &mut cx), Poll::Ready(Ok(1))));
        assert!(idle.close_oldest(&peer.ip()));
        assert!(matches!(parking.poll_peek(&idle, &peer, &server, &mut cx), Poll::Ready(Ok(0))));
        assert!(matches!(peek_socket(&server, &mut cx), Poll::Ready(Ok(1))));
    }
}
