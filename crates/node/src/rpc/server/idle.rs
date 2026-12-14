//! Idle HTTP connections, each marked with the order in which it began to wait.

use core::net::{IpAddr, SocketAddr};
use core::sync::atomic::{AtomicU64, Ordering};
use core::task::{Context, Poll};
use std::sync::Arc;

use futures::task::AtomicWaker;
use parking_lot::Mutex;
use tokio::net::TcpStream;

use crate::rpc::server::input;

/// The mark of a connection that is not waiting idle.
const ACTIVE: u64 = u64::MAX;
/// The mark of the idle connection the acceptor has chosen to close.
const CHOSEN: u64 = u64::MAX - 1;

/// A listener's idle marks. A waiting connection takes the next mark and stores it in its own
/// entry.
#[derive(Default)]
#[expect(
    clippy::disallowed_types,
    reason = "a waiting connection numbers its wait and decides its close without a shared lock"
)]
pub(crate) struct Idle {
    next: AtomicU64,
    connections: Arc<Mutex<Slots>>,
}

/// The entry of each connection that has waited idle, in the slot it keeps until it closes.
#[derive(Default)]
struct Slots {
    entries: Vec<Option<Arc<Entry>>>,
    free: Vec<usize>,
}

/// The connection and the acceptor decide by exchanging `mark`: the connection takes it back
/// to read its input, the acceptor takes it to close the connection.
#[expect(
    clippy::disallowed_types,
    reason = "a waiting connection numbers its wait and decides its close without a shared lock"
)]
struct Entry {
    mark: AtomicU64,
    waker: AtomicWaker,
    /// The connection's peer, canonical, so an arrival can replace one of its own first.
    address: IpAddr,
}

impl Idle {
    /// Chooses and wakes the longest-waiting connection from `address`, or from any address if
    /// none from `address` is waiting, among the marks observed in one pass. A connection that
    /// starts waiting during the pass may be passed over. Returns whether the single claim won.
    pub(crate) fn close_oldest(&self, address: &IpAddr) -> bool {
        let chosen = {
            let slots = self.connections.lock();
            let mut oldest = (CHOSEN, None);
            let mut own = (CHOSEN, None);
            for entry in slots.entries.iter().flatten() {
                // reason: the exchange decides; the mark publishes no other memory.
                let mark = entry.mark.load(Ordering::Relaxed);
                if mark < oldest.0 {
                    oldest = (mark, Some(entry));
                }
                if mark < own.0 && entry.address == *address {
                    own = (mark, Some(entry));
                }
            }
            let (mark, entry) = if own.1.is_some() { own } else { oldest };
            let Some(entry) = entry else { return false };
            // reason: as above, the exchange alone decides between the acceptor and the connection.
            if entry
                .mark
                .compare_exchange(mark, CHOSEN, Ordering::Relaxed, Ordering::Relaxed)
                .is_err()
            {
                return false;
            }
            Arc::clone(entry)
        };
        chosen.waker.wake();
        true
    }

    #[expect(
        clippy::disallowed_types,
        reason = "a waiting connection numbers its wait and decides its close without a shared lock"
    )]
    fn register(&self, address: &IpAddr) -> Registered {
        let entry = Arc::new(Entry {
            mark: AtomicU64::new(ACTIVE),
            waker: AtomicWaker::new(),
            address: *address,
        });
        let mut slots = self.connections.lock();
        let slot = match slots.free.pop() {
            Some(slot) => slot,
            None => {
                slots.entries.push(None);
                slots.entries.len() - 1
            }
        };
        *slots.entries.get_mut(slot).expect("a slot lies within the entries") =
            Some(Arc::clone(&entry));
        drop(slots);
        Registered { entry, slot, connections: Arc::clone(&self.connections) }
    }
}

/// A connection's entry, registered on its first idle wait and removed when it closes.
#[clippy::has_significant_drop]
struct Registered {
    entry: Arc<Entry>,
    slot: usize,
    connections: Arc<Mutex<Slots>>,
}

impl Registered {
    fn park(&self, idle: &Idle) -> u64 {
        // reason: marks only need to be distinct and increasing; the exchange decides.
        let mark = idle.next.fetch_add(1, Ordering::Relaxed);
        // reason: the acceptor reads the mark only to choose; the exchange decides.
        self.entry.mark.store(mark, Ordering::Relaxed);
        mark
    }

    fn chosen(&self) -> bool {
        // reason: read after the waker is registered, so a later choice wakes the task again.
        self.entry.mark.load(Ordering::Relaxed) == CHOSEN
    }

    /// Takes the mark back for the connection: false if the acceptor took it first.
    fn resume(&self, mark: u64) -> bool {
        // reason: the exchange alone decides between the connection and the acceptor.
        self.entry.mark.compare_exchange(mark, ACTIVE, Ordering::Relaxed, Ordering::Relaxed).is_ok()
    }
}

impl Drop for Registered {
    fn drop(&mut self) {
        let mut slots = self.connections.lock();
        if let Some(entry) = slots.entries.get_mut(self.slot) {
            *entry = None;
        }
        slots.free.push(self.slot);
    }
}

/// A connection's idle registration, made on its first idle wait, and the mark of the wait
/// in progress. A wait left unfinished keeps its mark until the next poll or the close.
#[derive(Default)]
pub(crate) struct Parking {
    registered: Option<Registered>,
    mark: Option<u64>,
}

impl Parking {
    /// Polls for the first byte as `poll_peek` does, marked idle meanwhile: `Ok(0)` once the
    /// acceptor has chosen this connection, even if input arrived at the same time.
    pub(crate) fn poll_peek(
        &mut self,
        idle: &Idle,
        peer: &SocketAddr,
        stream: &TcpStream,
        cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<usize>> {
        let registered =
            self.registered.get_or_insert_with(|| idle.register(&peer.ip().to_canonical()));
        let mark = *self.mark.get_or_insert_with(|| registered.park(idle));
        let Poll::Ready(result) = input::poll_peek(stream, cx) else {
            registered.entry.waker.register(cx.waker());
            return if registered.chosen() { Poll::Ready(Ok(0)) } else { Poll::Pending };
        };
        self.mark = None;
        Poll::Ready(if registered.resume(mark) { result } else { Ok(0) })
    }
}

#[cfg(test)]
mod tests {
    use core::net::{IpAddr, Ipv4Addr};
    use core::task::{Context, Poll, Waker};

    use tokio::io::AsyncWriteExt as _;

    use crate::rpc::server::idle::{Idle, Parking};
    use crate::rpc::server::input;

    const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    /// The connection takes its mark back first, then a later mark is claimed first; a mark
    /// from an earlier wait no longer counts.
    #[test]
    fn the_mark_exchange_decides_in_either_order() {
        let idle = Idle::default();
        let registered = idle.register(&LOCAL);
        let first = registered.park(&idle);
        assert!(registered.resume(first));
        assert!(!idle.close_oldest(&LOCAL));
        let second = registered.park(&idle);
        assert!(!registered.resume(first));
        assert!(idle.close_oldest(&LOCAL));
        assert!(registered.chosen());
        assert!(!registered.resume(second));
        assert!(!idle.close_oldest(&LOCAL));
    }

    const OTHER: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 1));
    const THIRD: IpAddr = IpAddr::V4(Ipv4Addr::new(192, 0, 2, 2));

    /// An arrival chooses the longest-waiting connection of its own address even when another
    /// address has waited longer, and the longest-waiting of any address when none of its own
    /// waits.
    #[test]
    fn an_arrival_chooses_its_own_address_first() {
        let idle = Idle::default();
        let other = idle.register(&OTHER);
        let older = idle.register(&LOCAL);
        let newer = idle.register(&LOCAL);
        let _ = other.park(&idle);
        let _ = older.park(&idle);
        let _ = newer.park(&idle);
        assert!(idle.close_oldest(&LOCAL));
        assert!(older.chosen());
        assert!(!other.chosen());
        assert!(!newer.chosen());
        assert!(idle.close_oldest(&THIRD));
        assert!(other.chosen());
        assert!(!newer.chosen());
    }

    /// The connection and the acceptor race for the same mark. Exactly one wins, and a mark
    /// taken back by the connection is never chosen.
    #[test]
    #[expect(
        clippy::disallowed_types,
        reason = "the barrier starts both sides of the exchange together"
    )]
    fn the_mark_exchange_race_has_one_winner() {
        for _ in 0..2_000 {
            let idle = Idle::default();
            let registered = idle.register(&LOCAL);
            let mark = registered.park(&idle);
            let start = std::sync::Barrier::new(2);
            let (resumed, chosen) = std::thread::scope(|scope| {
                let connection = std::thread::Builder::new()
                    .spawn_scoped(scope, || {
                        let _ = start.wait();
                        registered.resume(mark)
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
        let idle = Idle::default();
        let mut parking = Parking::default();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(parking.poll_peek(&idle, &peer, &server, &mut cx).is_pending());
        client.write_all(b"x").await.unwrap();
        server.readable().await.unwrap();
        assert!(matches!(input::poll_peek(&server, &mut cx), Poll::Ready(Ok(1))));
        assert!(idle.close_oldest(&peer.ip()));
        assert!(matches!(parking.poll_peek(&idle, &peer, &server, &mut cx), Poll::Ready(Ok(0))));
        assert!(matches!(input::poll_peek(&server, &mut cx), Poll::Ready(Ok(1))));
    }
}
