//! The serving process's sockets on which the node lends it query workers.

use core::cmp::Reverse;
use core::convert::Infallible;
use core::fmt;
use core::mem::DropGuard;
use core::net::IpAddr;
use core::ops::Bound;
use core::pin::pin;
use core::time::Duration;
use std::collections::{BTreeMap, btree_map};
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode as _};
use parking_lot::Mutex;
use shukuzo_core::block::Block;
use shukuzo_store::frame::{self, FrameError};
use sp_runtime::generic::BlockId;
use tokio::io::AsyncWriteExt as _;
use tokio::net::UnixStream;
use tokio::net::unix::{ReadHalf, WriteHalf};
use tokio::sync::oneshot;
use tokio::sync::oneshot::error::TryRecvError;
use tokio::time::Instant;

use crate::boundary::wire::{FlightEnding, FlightExecReply, FlightExecRequest, Request, WireError};
use crate::boundary::{self, BoundaryError, OnFatal};

const CLOSED: BoundaryError = BoundaryError::Frame(FrameError::Closed);

/// Sockets to the node that carry one statement each at a time.
pub struct FlightLanes {
    /// Absent once a lane has failed.
    line: Mutex<Option<Line>>,
    /// The time of a block. A statement that runs for longer keeps its worker only as long as no
    /// client waits without one.
    block: Duration,
    on_fatal: OnFatal,
}

/// A statement's client and its number in the order that all came.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct Place {
    client: Option<IpAddr>,
    number: u64,
}

/// Whether a statement enters the line for the first time or returns after preemption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Caller {
    /// A new statement of this client address.
    New(Option<IpAddr>),
    /// A preempted statement re-entering at its original line place and pool admission order.
    Retry {
        /// Original place in the serving line.
        place: Place,
        /// Original pool admission number.
        admitted: u64,
    },
}

/// Candidate running statement ordered by relief priority: active share of a due statement,
/// elapsed runtime, then oldest arrival.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Victim {
    due: usize,
    ran: Duration,
    order: Reverse<u64>,
    place: Place,
}

/// The statements that wait for a worker and those that have one. Idle lanes ask for the waiting
/// statements of the clients with the fewest workers and in-flight asks, ties to the first come.
#[derive(Default)]
struct Line {
    waiting: BTreeMap<Place, Waiting>,
    working: BTreeMap<Place, Working>,
    /// When each waiting client without a worker started waiting without one.
    waited: BTreeMap<Option<IpAddr>, Instant>,
    /// The lanes that carry no statement.
    idle: Vec<UnixStream>,
    /// The statements currently asking the node on a lane. Dropping a sender takes the ask back.
    asks: BTreeMap<Place, oneshot::Sender<Infallible>>,
    came: u64,
}

struct Waiting {
    request: FlightExecRequest,
    opened: oneshot::Sender<Result<FlightLease, BoundaryError>>,
}

struct Working {
    since: Instant,
    /// Ends the statement for the reason it is sent, once.
    end: Option<oneshot::Sender<BoundaryError>>,
}

/// The worker that the node lent one statement. Dropping it cancels the statement.
#[derive(Debug)]
pub struct FlightLease {
    /// The block the statement reads.
    pub head: (u32, sp_core::H256),
    /// Node-assigned admission number for this statement.
    pub admitted: u64,
    /// The statement's original place in the line, preserved across pre-first-frame retries.
    pub place: Place,
    /// The worker's end of the statement.
    pub worker: UnixStream,
    /// How the statement ended, once the worker is done or the node has ended it.
    pub ending: FlightOutcome,
}

/// Waits for the node's word on how a statement ended. Dropping it cancels the statement.
#[derive(Debug)]
pub struct FlightOutcome(oneshot::Receiver<Result<FlightEnding, BoundaryError>>);

impl FlightOutcome {
    /// The ending. The caller has let go of the worker.
    pub async fn wait(self) -> Result<FlightEnding, BoundaryError> {
        self.0.await.unwrap_or(Err(CLOSED))
    }
}

impl fmt::Debug for FlightLanes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightLanes").field("block", &self.block).finish_non_exhaustive()
    }
}

impl FlightLanes {
    /// Registers `sockets`, of which there is at least one, with the current runtime.
    ///
    /// `block` is the time that the chain gives a block, if it gives one. A lane that fails closes
    /// them all and calls `on_fatal`.
    pub fn try_new(
        sockets: Vec<std::os::unix::net::UnixStream>,
        block: Option<Duration>,
        on_fatal: OnFatal,
    ) -> Result<Self, BoundaryError> {
        if sockets.is_empty() {
            return Err(CLOSED);
        }
        let idle: Vec<_> = sockets.into_iter().map(registered).collect::<Result<_, _>>()?;
        let line = Mutex::new(Some(Line { idle, ..Line::default() }));
        Ok(Self { line, block: block.unwrap_or(Duration::MAX), on_fatal })
    }

    /// Waits for a worker for `caller` at `head`. Dropping the call cancels the statement.
    pub async fn open(
        self: &Arc<Self>,
        caller: &Caller,
        head: Option<&BlockId<Block>>,
    ) -> Result<FlightLease, BoundaryError> {
        let admitted = match *caller {
            Caller::New(_) => None,
            Caller::Retry { place: _, admitted } => Some(admitted),
        };
        let request = FlightExecRequest { head: head.copied(), admitted };
        let (opened, mut lease) = oneshot::channel();
        let waiting = Waiting { request, opened };
        let (place, mut left) = self
            .arrange(|line| {
                let place = line.join(caller, waiting);
                let left = line
                    .waited
                    .get(&place.client)
                    .map(|since| self.block.saturating_sub(since.elapsed()))
                    .unwrap_or(self.block);
                Some((place, left))
            })
            .ok_or(CLOSED)?;
        // The statement leaves the line with its caller.
        let place = DropGuard::new(place, |place| {
            drop(self.arrange(|line| line.finish_ask(&place, None)));
        });
        // Bound: each pass waits until a statement of another client can be due.
        loop {
            tokio::select! {
                biased;
                outcome = &mut lease => return outcome.unwrap_or(Err(CLOSED)),
                () = tokio::time::sleep(left) => {}
            }
            if let Some(line) = &mut *self.line.lock() {
                left = line.relieve(&place, self.block);
            }
        }
    }

    /// Changes the line, dispatches waiting statements onto idle lanes in fairness order, and
    /// cancels lower-priority in-flight asks when no idle lane remains.
    fn arrange<T, C: FnOnce(&mut Line) -> Option<T>>(self: &Arc<Self>, change: C) -> Option<T> {
        let mut line = self.line.lock();
        let line = line.as_mut()?;
        let changed = change(line);
        // Bound: each pass pops one idle lane.
        while !line.idle.is_empty()
            && let Some(place) = line.next_unasked()
        {
            let Some(&Waiting { request, opened: _ }) = line.waiting.get(&place) else { break };
            let Some(lane) = line.idle.pop() else { break };
            let (asks, taken_back) = oneshot::channel();
            drop(line.asks.insert(place, asks));
            let lanes = Arc::clone(self);
            drop(tokio::spawn(async move {
                lanes.follow(lane, &place, &request, taken_back).await;
            }));
        }
        if line.idle.is_empty() {
            // Bound: each pass removes one in-flight ask.
            while let Some(waiter) = line.next_unasked()
                && let Some(&victim) =
                    line.asks.keys().max_by_key(|place| line.assigned_priority(place))
                && line.ask_priority(&waiter) < line.assigned_priority(&victim)
            {
                drop(line.asks.remove(&victim));
            }
        }
        changed
    }

    /// Follows one statement to the node's last word on it, whether or not its caller waits.
    async fn follow(
        self: &Arc<Self>,
        mut lane: UnixStream,
        place: &Place,
        request: &FlightExecRequest,
        asks: oneshot::Receiver<Infallible>,
    ) {
        let exchanged = match exchange(self, &mut lane, place, request, asks).await {
            Ok(exchanged) => exchanged,
            Err(error) => {
                *self.line.lock() = None;
                return (self.on_fatal)(&BoundaryError::Frame(error));
            }
        };
        let _ = self.arrange(|line| {
            line.idle.push(lane);
            if exchanged.worked {
                line.finish_working(place);
            }
            Some(())
        });
        if let Some(Delivery { ended, last }) = exchanged.outcome {
            // reason: nobody waits for the end of a cancelled statement; sent after `finish_working`
            // so a retrying caller cannot re-enter `waiting` while `place` is still in `working`.
            ended.send(last).unwrap_or(());
        }
    }
}

impl Line {
    fn join(&mut self, caller: &Caller, waiting: Waiting) -> Place {
        let place = match *caller {
            Caller::New(client) => {
                self.came += 1;
                Place { client, number: self.came }
            }
            Caller::Retry { place, admitted: _ } => place,
        };
        drop(self.waiting.insert(place, waiting));
        if self.workers(&place) == 0
            && let btree_map::Entry::Vacant(slot) = self.waited.entry(place.client)
        {
            let _ = slot.insert(Instant::now());
        }
        place
    }

    fn finish_ask(
        &mut self,
        place: &Place,
        end: Option<oneshot::Sender<BoundaryError>>,
    ) -> Option<Waiting> {
        drop(self.asks.remove(place));
        let waiting = self.waiting.remove(place)?;
        if let Some(end) = end {
            let working = Working { since: Instant::now(), end: Some(end) };
            drop(self.working.insert(*place, working));
            let _ = self.waited.remove(&place.client);
        } else if self.first_of(place).is_none() {
            let _ = self.waited.remove(&place.client);
        }
        Some(waiting)
    }

    fn finish_working(&mut self, place: &Place) {
        if self.working.remove(place).is_some()
            && self.workers(place) == 0
            && self.first_of(place).is_some()
        {
            let _ = self.waited.insert(place.client, Instant::now());
        }
    }

    /// The first statement that waits strictly behind `place`.
    #[expect(clippy::disallowed_methods, reason = "an unbounded end cannot precede the start")]
    fn first_after(&self, place: &Place) -> Option<Place> {
        self.waiting
            .range((Bound::Excluded(place), Bound::Unbounded))
            .next()
            .map(|(first, _)| *first)
    }

    /// The first waiting statement of the client of `place`.
    fn first_of(&self, place: &Place) -> Option<Place> {
        self.first_after(&Place { client: place.client, number: 0 })
            .filter(|first| first.client == place.client)
    }

    /// How many workers the client of `place` holds, including any still reaping.
    fn workers(&self, place: &Place) -> usize {
        self.working.keys().filter(|working| working.client == place.client).count()
    }

    /// How many non-ending workers the client of `place` holds.
    fn active_workers(&self, place: &Place) -> usize {
        self.working
            .iter()
            .filter(|(working, state)| working.client == place.client && state.end.is_some())
            .count()
    }

    /// How many workers and in-flight asks the client of `place` currently holds.
    fn claimed(&self, place: &Place) -> usize {
        let asking = self.asks.keys().filter(|asking| asking.client == place.client).count();
        self.workers(place) + asking
    }

    fn ask_priority(&self, place: &Place) -> (usize, u64) {
        (self.claimed(place), place.number)
    }

    fn assigned_priority(&self, place: &Place) -> (usize, u64) {
        (self.claimed(place).saturating_sub(1), place.number)
    }

    /// The waiting statement not yet asking that has highest fairness priority.
    fn next_unasked(&self) -> Option<Place> {
        let mut cursor = self.first_after(&Place::default());
        let mut best: Option<((usize, u64), Place)> = None;
        // Bound: each pass skips one entry in `asks` or advances past one client.
        while let Some(place) = cursor {
            if self.asks.contains_key(&place) {
                cursor = self.first_after(&place);
                continue;
            }
            let priority = self.ask_priority(&place);
            if best.is_none_or(|(best_priority, _)| priority < best_priority) {
                best = Some((priority, place));
            }
            cursor = self.first_after(&Place { client: place.client, number: u64::MAX });
        }
        best.map(|(_, place)| place)
    }

    /// Ends one statement if `place` is the first that waits of a client that has been without a
    /// worker for `block`: of the non-ending statements that have run for `block`, the oldest of
    /// the client with the most active workers. Withdraws in-flight asks of clients that already
    /// hold a worker so the freed worker goes to a waiting workerless client. Returns when to look
    /// again.
    fn relieve(&mut self, place: &Place, block: Duration) -> Duration {
        if self.working.is_empty() || self.first_of(place) != Some(*place) {
            return block;
        }
        let Some(&since) = self.waited.get(&place.client) else { return block };
        let waited = since.elapsed();
        if waited < block {
            return block.saturating_sub(waited);
        }
        let mut victim: Option<Victim> = None;
        for (running, working) in &self.working {
            if working.end.is_none() {
                continue;
            }
            let ran = working.since.elapsed();
            let due = if ran < block { 0 } else { self.active_workers(running) };
            let candidate = Victim { due, ran, order: Reverse(running.number), place: *running };
            if victim.is_none_or(|best| candidate > best) {
                victim = Some(candidate);
            }
        }
        let Some(Victim { due: _, ran, order: _, place: longest }) = victim else { return block };
        if ran < block {
            return block.saturating_sub(ran);
        }
        self.asks.retain(|asking, _| {
            !self.working.keys().any(|working| working.client == asking.client)
        });
        if let Some(end) = self.working.get_mut(&longest).and_then(|working| working.end.take()) {
            // reason: the node's last word on the statement can come first.
            drop(end.send(BoundaryError::Ended { ran, waited }));
        }
        block
    }
}

fn registered(socket: std::os::unix::net::UnixStream) -> Result<UnixStream, FrameError> {
    socket.set_nonblocking(true).map_err(FrameError::from_io)?;
    UnixStream::from_std(socket).map_err(FrameError::from_io)
}

type Outcome = Result<FlightEnding, BoundaryError>;

struct Delivery {
    ended: oneshot::Sender<Outcome>,
    last: Outcome,
}

struct Exchanged {
    worked: bool,
    outcome: Option<Delivery>,
}

/// Runs one statement on `lane` and returns whether it entered `Line::working` along with any
/// pending `FlightOutcome` reply to deliver after `finish_working`.
async fn exchange(
    lanes: &Arc<FlightLanes>,
    lane: &mut UnixStream,
    place: &Place,
    request: &FlightExecRequest,
    mut asks: oneshot::Receiver<Infallible>,
) -> Result<Exchanged, FrameError> {
    let (mut replies, mut requests) = lane.split();
    let request = Request::FlightExec(*request).encode();
    frame::write_request_async(&mut requests, &request, boundary::MAX_REQUEST_BYTES).await?;
    let taken_back = async { drop((&mut asks).await) };
    let answered = answer(&mut replies, &mut requests, taken_back).await?;
    let (head, admitted) = match answered {
        Ok(FlightExecReply { head, admitted }) => (head, admitted),
        Err(error) => {
            let waiting = lanes.arrange(|line| {
                // A request that was taken back leaves its statement in the line.
                if asks.try_recv() != Err(TryRecvError::Empty) {
                    return None;
                }
                line.finish_ask(place, None)
            });
            if let Some(waiting) = waiting {
                // reason: nobody waits for a cancelled statement.
                waiting.opened.send(Err(BoundaryError::Remote(error))).unwrap_or(());
            }
            return Ok(Exchanged { worked: false, outcome: None });
        }
    };
    let received = frame::receive_descriptor_async(replies.as_ref())
        .await
        .and_then(|worker| registered(std::os::unix::net::UnixStream::from(worker)));
    let (mut ended, ending) = oneshot::channel();
    let lease = match received {
        Ok(worker) => {
            Ok(FlightLease { head, admitted, place: *place, worker, ending: FlightOutcome(ending) })
        }
        Err(FrameError::Io(error)) if crate::listener::is_descriptor_exhaustion(&error) => {
            // The statement has nobody who reads it, and is cancelled.
            drop(ending);
            Err(BoundaryError::Frame(FrameError::Io(error)))
        }
        Err(error) => return Err(error),
    };
    let (end, ends) = oneshot::channel();
    let leased = lease.is_ok();
    let waiting = lanes.arrange(|line| {
        if asks.try_recv() != Err(TryRecvError::Empty) {
            return None;
        }
        line.finish_ask(place, if leased { Some(end) } else { None })
    });
    let worked = leased && waiting.is_some();
    // A lease that nobody takes is dropped here, which cancels its statement.
    match waiting {
        Some(waiting) => drop(waiting.opened.send(lease)),
        None => drop(lease),
    }
    let mut why = None;
    let cancelled = async {
        tokio::select! {
            Ok(error) = ends => why = Some(error),
            () = ended.closed() => {}
        }
    };
    let last = answer(&mut replies, &mut requests, cancelled).await?;
    let last = match (last, why) {
        (Err(WireError::FlightCancelled), Some(error)) => Err(error),
        (last, _) => last.map_err(BoundaryError::Remote),
    };
    Ok(Exchanged { worked, outcome: Some(Delivery { ended, last }) })
}

/// Reads the node's next answer. The statement is cancelled once `cancelled` is done.
async fn answer<T: Decode, C: Future<Output = ()>>(
    replies: &mut ReadHalf<'_>,
    requests: &mut WriteHalf<'_>,
    cancelled: C,
) -> Result<Result<T, WireError>, FrameError> {
    let mut reply = pin!(frame::read_raw_async(replies));
    let raw = tokio::select! {
        biased;
        raw = &mut reply => raw?,
        () = cancelled => {
            requests.write_all(&boundary::FLIGHT_CANCEL_PREFIX).await.map_err(FrameError::from_io)?;
            reply.await?
        }
    };
    match raw {
        Ok(bytes) => frame::decode_reply(&bytes).map(Ok),
        Err(bytes) => frame::decode_error(&bytes).map(Err),
    }
}

#[cfg(test)]
mod tests {
    use core::net::IpAddr;
    use core::time::Duration;
    use std::io::Read as _;
    use std::os::fd::AsFd as _;
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;
    use std::thread;

    use shukuzo_store::frame::Frames;
    use tokio::sync::oneshot;
    use tokio::sync::oneshot::error::TryRecvError;
    use tokio::time::{self, Instant};

    use crate::boundary::flight::{Caller, FlightLanes, Line, Place, Waiting, Working};
    use crate::boundary::wire::{
        FlightEnding, FlightExecReply, FlightExecRequest, FlightExit, Request, WireError,
    };
    use crate::boundary::{self, BoundaryError};

    const BLOCK: Duration = Duration::from_secs(12);
    const SECOND: Duration = Duration::from_secs(1);

    fn address(client: u8) -> IpAddr {
        IpAddr::from([192, 0, 2, client])
    }

    impl Line {
        fn wait(&mut self, client: u8) -> Place {
            let request = FlightExecRequest { head: None, admitted: None };
            let waiting = Waiting { request, opened: oneshot::channel().0 };
            self.join(&Caller::New(Some(address(client))), waiting)
        }

        fn work(&mut self, client: u8) -> (Place, oneshot::Receiver<BoundaryError>) {
            self.came += 1;
            let (end, ends) = oneshot::channel();
            let working = Working { since: Instant::now(), end: Some(end) };
            let place = Place { client: Some(address(client)), number: self.came };
            drop(self.working.insert(place, working));
            let _ = self.waited.remove(&place.client);
            (place, ends)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_worker_goes_to_the_client_with_the_fewest_and_then_to_the_first() {
        let mut line = Line::default();
        let _ends = [line.work(1), line.work(1), line.work(2)];
        let [most, fewer, none, none_later] = [1, 2, 3, 4].map(|client| line.wait(client));
        for next in [none, none_later, fewer, most] {
            assert_eq!(line.next_unasked(), Some(next));
            drop(line.waiting.remove(&next));
        }
        assert_eq!(line.next_unasked(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_without_a_worker_gets_one_after_a_block() {
        let mut line = Line::default();
        let [first, second] = [line.wait(3), line.wait(3)];
        time::advance(3 * SECOND).await;
        let (_, mut alone) = line.work(1);
        time::advance(SECOND).await;
        let (_, mut longest) = line.work(2);
        time::advance(SECOND).await;
        let (_, mut shorter) = line.work(2);

        // Wait time must reach a block before checking running statements.
        assert_eq!(line.relieve(&first, BLOCK), 7 * SECOND);
        time::advance(7 * SECOND).await;
        // Once the client has waited a block, it waits until the oldest statement has run a block.
        assert_eq!(line.relieve(&first, BLOCK), 3 * SECOND);
        time::advance(5 * SECOND).await;
        // The first statement speaks for its client.
        assert_eq!(line.relieve(&second, BLOCK), BLOCK);
        assert_eq!(longest.try_recv().unwrap_err(), TryRecvError::Empty);
        assert_eq!(line.relieve(&first, BLOCK), BLOCK);
        let ended = longest.try_recv().unwrap();
        assert_eq!(
            ended.to_string(),
            "query ended after 13 s for a client that had waited 17 s for a query worker, try it again"
        );
        assert_eq!(shorter.try_recv().unwrap_err(), TryRecvError::Empty);
        assert_eq!(alone.try_recv().unwrap_err(), TryRecvError::Empty);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_ends_for_a_client_that_has_a_worker() {
        let mut line = Line::default();
        let mut ends = [line.work(1).1, line.work(1).1, line.work(2).1];
        let waiting = [line.wait(1), line.wait(2)];
        time::advance(100 * BLOCK).await;
        for place in &waiting {
            assert_eq!(line.relieve(place, BLOCK), BLOCK);
        }
        for end in &mut ends {
            assert_eq!(end.try_recv().unwrap_err(), TryRecvError::Empty);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn relief_withdraws_asks_of_clients_that_already_hold_a_worker() {
        let mut line = Line::default();
        let (_, mut running) = line.work(1);
        let busy_ask = line.wait(1);
        let free_ask = line.wait(2);
        let waiter = line.wait(3);
        let (busy_tx, mut busy_rx) = oneshot::channel();
        let (free_tx, mut free_rx) = oneshot::channel();
        drop(line.asks.insert(busy_ask, busy_tx));
        drop(line.asks.insert(free_ask, free_tx));
        time::advance(BLOCK).await;
        assert_eq!(line.relieve(&waiter, BLOCK), BLOCK);
        let _ = running.try_recv().unwrap();
        assert_eq!(busy_rx.try_recv().unwrap_err(), TryRecvError::Closed);
        assert_eq!(free_rx.try_recv().unwrap_err(), TryRecvError::Empty);
    }

    #[tokio::test(start_paused = true)]
    async fn reaping_statements_do_not_inflate_share_and_older_ties_go_first() {
        let mut line = Line::default();
        let (_, mut a_first) = line.work(1);
        time::advance(5 * SECOND).await;
        let (_, mut b_only) = line.work(2);
        time::advance(10 * SECOND).await;
        let (_, mut a_second) = line.work(1);
        let c_wait = line.wait(3);
        let d_wait = line.wait(4);
        time::advance(BLOCK).await;

        // Client 3 ends client 1's oldest statement (`a_first`, 27 s).
        assert_eq!(line.relieve(&c_wait, BLOCK), BLOCK);
        let _ = a_first.try_recv().unwrap();
        // While `a_first` is still reaping, client 1 and client 2 hold one active worker each, so
        // client 4 ends client 2's older `b_only` (22 s) rather than client 1's `a_second` (12 s).
        assert_eq!(line.relieve(&d_wait, BLOCK), BLOCK);
        let _ = b_only.try_recv().unwrap();
        assert_eq!(a_second.try_recv().unwrap_err(), TryRecvError::Empty);

        // Equal run times break toward the older statement.
        let mut tied = Line::default();
        let (_, mut older) = tied.work(1);
        let (_, mut newer) = tied.work(1);
        let waiter = tied.wait(2);
        time::advance(BLOCK).await;
        assert_eq!(tied.relieve(&waiter, BLOCK), BLOCK);
        let _ = older.try_recv().unwrap();
        assert_eq!(newer.try_recv().unwrap_err(), TryRecvError::Empty);
    }

    #[tokio::test(start_paused = true)]
    async fn wait_time_starts_when_a_client_loses_its_last_worker() {
        let mut line = Line::default();
        let (_, mut a_work) = line.work(1);
        let (b_work, _b_end) = line.work(2);
        let b_wait = line.wait(2);
        time::advance(11 * SECOND).await;
        // Client 2 loses its last worker after 11 s; another client takes the freed lane.
        line.finish_working(&b_work);
        let (_, _c_end) = line.work(3);
        time::advance(SECOND).await;
        // Client 2 has only waited 1 s without a worker, so nothing ends yet.
        assert_eq!(line.relieve(&b_wait, BLOCK), 11 * SECOND);
        assert_eq!(a_work.try_recv().unwrap_err(), TryRecvError::Empty);
        time::advance(11 * SECOND).await;
        assert_eq!(line.relieve(&b_wait, BLOCK), BLOCK);
        let ended = a_work.try_recv().unwrap();
        assert_eq!(
            ended.to_string(),
            "query ended after 23 s for a client that had waited 12 s for a query worker, try it again"
        );
    }

    #[tokio::test]
    async fn idle_lanes_ask_in_parallel_and_preempt_lower_priority_asks_when_full() {
        let (lane_a, node_a) = UnixStream::pair().unwrap();
        let (lane_b, node_b) = UnixStream::pair().unwrap();
        let lanes =
            Arc::new(FlightLanes::try_new(vec![lane_a, lane_b], None, Arc::new(|_| {})).unwrap());
        let (both_seen_tx, both_seen_rx) = oneshot::channel();
        let (cancelled_tx, cancelled_rx) = oneshot::channel();
        let node = thread::spawn(move || {
            let (node_a, node_b) = (Arc::new(node_a), Arc::new(node_b));
            // Both simultaneous opens reach the node on separate lanes before either replies.
            let Some(Request::FlightExec(_)) =
                boundary::read_request(&node_a, &mut Default::default()).unwrap()
            else {
                panic!("expected first FlightExec on lane A");
            };
            let Some(Request::FlightExec(_)) =
                boundary::read_request(&node_b, &mut Default::default()).unwrap()
            else {
                panic!("expected second FlightExec on lane B");
            };
            both_seen_tx.send(()).unwrap();

            // Admit the first open on lane B (since `idle.pop()` took lane B first, admit whichever
            // socket is `node_b`, and keep `node_a` asking for client 1's second statement).
            let mut frames_b = Frames::new(Arc::clone(&node_b), |sock| sock);
            let (worker_node, worker_serving) = UnixStream::pair().unwrap();
            let head = FlightExecReply { head: (1, sp_core::H256::repeat_byte(1)), admitted: 1 };
            boundary::reply_flight_open(&mut frames_b, Ok((&head, worker_serving.as_fd())))
                .unwrap();
            drop(worker_serving);

            // Client 2 arrives while lane A is asking for client 1's second statement -> cancels lane A.
            let mut cancel = [0_u8; 4];
            (&*node_a).read_exact(&mut cancel).unwrap();
            assert_eq!(cancel, boundary::FLIGHT_CANCEL_PREFIX);
            let mut frames_a = Frames::new(Arc::clone(&node_a), |sock| sock);
            boundary::reply_flight_open(&mut frames_a, Err(&WireError::FlightCancelled)).unwrap();
            cancelled_tx.send(()).unwrap();

            // Lane A is now reused for client 2, and then for client 1's retried second statement.
            for _ in 0..2 {
                let Some(Request::FlightExec(_)) =
                    boundary::read_request(&node_a, &mut Default::default()).unwrap()
                else {
                    panic!("expected FlightExec on lane A");
                };
                boundary::reply_flight_open(&mut frames_a, Err(&WireError::EmptyPublication))
                    .unwrap();
            }

            // Finish client 1's first statement on lane B.
            let mut cancel_b = [0_u8; 4];
            (&*node_b).read_exact(&mut cancel_b).unwrap();
            drop(worker_node);
            let ending = FlightEnding { exit: FlightExit::Stopped, refusal: None };
            boundary::reply_flight_ending(&mut frames_b, &ending).unwrap();
        });

        let client_one = address(1);
        let client_two = address(2);
        let mut first = tokio::spawn({
            let lanes = Arc::clone(&lanes);
            async move { lanes.open(&Caller::New(Some(client_one)), None).await }
        });
        let mut second = tokio::spawn({
            let lanes = Arc::clone(&lanes);
            async move { lanes.open(&Caller::New(Some(client_one)), None).await }
        });
        both_seen_rx.await.unwrap();
        let (lease, other) = tokio::select! {
            lease = &mut first => (lease.unwrap().unwrap(), second),
            lease = &mut second => (lease.unwrap().unwrap(), first),
        };
        let third = tokio::spawn({
            let lanes = Arc::clone(&lanes);
            async move { lanes.open(&Caller::New(Some(client_two)), None).await }
        });
        cancelled_rx.await.unwrap();
        assert!(matches!(
            third.await.unwrap(),
            Err(BoundaryError::Remote(WireError::EmptyPublication))
        ));
        assert!(matches!(
            other.await.unwrap(),
            Err(BoundaryError::Remote(WireError::EmptyPublication))
        ));
        drop(lease);
        tokio::task::spawn_blocking(move || node.join().unwrap()).await.unwrap();
    }

    #[tokio::test]
    async fn retry_preserves_original_place_after_finish_working() {
        let mut line = Line::default();
        let (first, _first_end) = line.work(1);
        let second = line.wait(1);
        let other = line.wait(2);
        line.finish_working(&first);
        let request = FlightExecRequest { head: None, admitted: Some(1) };
        let retried = line.join(
            &Caller::Retry { place: first, admitted: 1 },
            Waiting { request, opened: oneshot::channel().0 },
        );
        assert_eq!(retried, first);
        assert!(retried.number < second.number);
        assert!(retried.number < other.number);
        // Same worker count (0): original place wins over client 1's later waiter and client 2.
        assert_eq!(line.next_unasked(), Some(first));
        assert!(line.waited.contains_key(&first.client));

        // Immediate retry on `ending.wait()` never collides with `line.working`.
        let (lane, node) = UnixStream::pair().unwrap();
        let lanes = Arc::new(FlightLanes::try_new(vec![lane], None, Arc::new(|_| {})).unwrap());
        let node = thread::spawn(move || {
            let node = Arc::new(node);
            let mut frames = Frames::new(Arc::clone(&node), |sock| sock);
            for (expected_admitted, exit) in
                [(None, FlightExit::Preempted), (Some(7), FlightExit::Exited(0))]
            {
                let Some(Request::FlightExec(exec)) =
                    boundary::read_request(&node, &mut Default::default()).unwrap()
                else {
                    panic!("expected FlightExec");
                };
                assert_eq!(exec.admitted, expected_admitted);
                let (worker_node, worker_serving) = UnixStream::pair().unwrap();
                let reply =
                    FlightExecReply { head: (1, sp_core::H256::repeat_byte(1)), admitted: 7 };
                boundary::reply_flight_open(&mut frames, Ok((&reply, worker_serving.as_fd())))
                    .unwrap();
                drop((worker_serving, worker_node));
                boundary::reply_flight_ending(&mut frames, &FlightEnding { exit, refusal: None })
                    .unwrap();
            }
        });
        let client = address(9);
        let first = lanes.open(&Caller::New(Some(client)), None).await.unwrap();
        let place = first.place;
        let admitted = first.admitted;
        drop(first.worker);
        assert_eq!(first.ending.wait().await.unwrap().exit, FlightExit::Preempted);
        // Immediately after `ending.wait()`, `place` must already be removed from `working`.
        assert!(!lanes.line.lock().as_ref().unwrap().working.contains_key(&place));
        let second = lanes.open(&Caller::Retry { place, admitted }, None).await.unwrap();
        assert_eq!(second.place, place);
        assert_eq!(second.admitted, admitted);
        drop(second.worker);
        assert_eq!(second.ending.wait().await.unwrap().exit, FlightExit::Exited(0));
        assert!(!lanes.line.lock().as_ref().unwrap().working.contains_key(&place));
        drop(lanes);
        tokio::task::spawn_blocking(move || node.join().unwrap()).await.unwrap();
    }
}
