//! Input allocations retain their node-wide completion credit until their last owner ends.

#[expect(
    clippy::disallowed_types,
    reason = "the pause flag is a bool the admission future and the connection task share on one thread"
)]
use core::cell::Cell;
use core::task::{Context, Poll};
use std::io::IoSliceMut;
use std::sync::Arc;

use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_store::StoreError;
use tokio::net::TcpStream;

use crate::rpc::server::{Budgets, framing};

pub(crate) const READ_BYTES: usize = 8192;
pub(crate) const OWNED_BYTES: usize = 64;
/// Both subscription registration paths in jsonrpsee 0.24.11 copy the request ID into
/// `PendingSubscriptionSink` and the response future (`server/rpc_module.rs:954,961`).
pub(crate) const SDK_ID_COPIES: usize = 2;
/// Raw input and either its replacement allocation or the SDK's owned parameters. The fixed
/// room covers a retained upgrade head and the bounded read-ahead at its HTTP handoff.
pub(crate) fn completion(maximum: usize) -> usize {
    2 * maximum + 2 * framing::HEAD_BYTES + 4 * READ_BYTES
}

pub(crate) fn completion_for(head: usize, capacity: usize) -> usize {
    2 * (head + capacity + OWNED_BYTES)
}

/// Receive storage, escaped decoding and the SDK's two owned subscription IDs: four buffers.
pub(crate) fn websocket_completion(maximum: usize) -> usize {
    completion(maximum) + SDK_ID_COPIES * maximum
}

pub(crate) fn websocket_workspace(length: usize) -> usize {
    (1 + SDK_ID_COPIES) * length + OWNED_BYTES
}

/// Whether the socket may have input: `true` as `receive` takes it.
pub(crate) fn ready(stream: &TcpStream, cx: &mut Context<'_>) -> Poll<std::io::Result<bool>> {
    stream.poll_read_ready(cx).map_ok(|()| true)
}

/// How far one receive may fill a buffer, and the credit that covers it.
#[derive(Clone, Copy)]
pub(crate) struct Room {
    pub maximum: usize,
    pub credit: usize,
}

fn would_block() -> std::io::Error {
    // plainstyle-allow(io-error-constructor): a new variant would need mapping back to `WouldBlock`.
    std::io::Error::from(std::io::ErrorKind::WouldBlock)
}

/// Reads what has arrived. Fewer bytes than there was room for are all of them, so the socket then
/// waits for its next event without the read that would find it empty.
pub(crate) fn read_arrived(
    stream: &TcpStream,
    room: &mut [IoSliceMut<'_>],
) -> std::io::Result<usize> {
    let length: usize = room.iter().map(|part| part.len()).sum();
    let mut read = Err(would_block());
    let cleared = stream.try_io(tokio::io::Interest::READABLE, || {
        read = stream.try_read_vectored(room);
        if read.as_ref().is_ok_and(|bytes| (1..length).contains(bytes)) {
            Err(would_block())
        } else {
            Ok(())
        }
    });
    // It only clears the readiness: `read` holds the outcome.
    let _ = cleared.ok();
    read
}

/// An input's bytes in the account of all inputs and in the root, which change together.
#[derive(Debug)]
pub(crate) struct Receipt {
    inputs: Charge,
    root: Charge,
}

impl Receipt {
    pub(crate) const fn bytes(&self) -> usize {
        self.root.bytes()
    }

    pub(crate) fn split(&mut self, bytes: usize) -> Self {
        Self { inputs: self.inputs.split(bytes), root: self.root.split(bytes) }
    }

    pub(crate) fn shrink(&mut self, bytes: usize) {
        self.inputs.shrink(bytes);
        self.root.shrink(bytes);
    }

    /// Waits for `bytes` beside the `own` that their owner holds.
    async fn wait(budgets: &Budgets, own: usize, bytes: usize) -> Result<Self, MemoryError> {
        let inputs = budgets.inputs.charge_wait_for(own, bytes).await?;
        let root = budgets.root.charge_wait_for(own, bytes).await?;
        Ok(Self { inputs, root })
    }

    fn absorb(&mut self, other: Self) {
        self.inputs.absorb(other.inputs);
        self.root.absorb(other.root);
    }
}

#[derive(Debug)]
enum Credit {
    Complete(Receipt),
    /// Retained input whose next receive needs its protocol's completion credit.
    Tail(Receipt),
}

/// Field order frees the allocation before releasing the charge that admitted it.
#[derive(Debug, Default)]
pub(crate) struct Buffer {
    bytes: Vec<u8>,
    credit: Option<Credit>,
}

impl Buffer {
    /// The bytes the buffer holds.
    pub(crate) fn bytes(&self) -> &Vec<u8> {
        &self.bytes
    }

    pub(crate) fn needs_admission(&self) -> bool {
        matches!(self.credit, Some(Credit::Tail(_)))
    }

    pub(crate) fn admitted(&self, allowance: usize) -> bool {
        matches!(&self.credit, Some(Credit::Complete(owner)) if owner.bytes() >= allowance)
    }

    pub(crate) fn next_capacity(&self, maximum: usize) -> usize {
        self.capacity_for((self.bytes.len() + READ_BYTES).min(maximum), maximum)
    }

    /// Before parsing the head, either the head or body may fill the next read.
    pub(crate) fn http_credit(&self, maximum: usize) -> usize {
        let capacity = self.next_capacity(maximum);
        2 * (capacity + capacity.min(framing::HEAD_BYTES))
    }

    /// Upgrade read-ahead can hold many messages. Each uses at least two header
    /// bytes and may retain its own receipt while the remaining tail is compacted.
    pub(crate) fn upgrade_credit(&self) -> usize {
        self.bytes.capacity() + self.bytes.len() * (5 + OWNED_BYTES / 2) + READ_BYTES
    }

    /// The bytes the buffer holds, to read into or consume.
    pub(crate) fn bytes_mut(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    /// The upgrade has one allocation owner before any WebSocket calls exist. Transfer its
    /// fixed control storage out of the prepaid headroom, keeping idle controls independent
    /// of body admission without a second reservation or a wait on this same credit.
    pub(crate) fn control(&mut self, bytes: usize) -> Receipt {
        let control = self.take(bytes);
        let owner = match self.credit.take().expect("the upgrade's input credit") {
            Credit::Complete(owner) | Credit::Tail(owner) => owner,
        };
        // Tiny complete frames in the upgrade's one-receive read-ahead fit HTTP's fixed
        // room. Continuing a message must first obtain WebSocket's four-buffer allowance.
        self.credit = Some(Credit::Tail(owner));
        control
    }

    pub(crate) fn workspace(&mut self, bytes: usize) -> Arc<Receipt> {
        Arc::new(self.take(bytes))
    }

    /// Completed input keeps only its allocation and room to compact an unconsumed tail.
    /// SDK parameters have their own receipt, so a subscription retains no unused completion credit.
    pub(crate) fn seal(&mut self, tail: usize) {
        let retained = self.bytes().capacity() + tail;
        let credit = self.credit.take().expect("a sealed body holds its admitted credit");
        let mut owner = match credit {
            Credit::Complete(owner) | Credit::Tail(owner) => owner,
        };
        owner.shrink(
            owner.bytes().checked_sub(retained).expect("prepaid allocation and compaction"),
        );
        self.credit = Some(Credit::Tail(owner));
    }

    /// Only a boundary receive can follow a completed HTTP body. Move those bounded bytes
    /// into the next request's allocation before its call waits, leaving this body in place.
    pub(crate) fn tail(&mut self, length: usize) -> Self {
        let tail = self.bytes.get(length..).expect("a completed body ends within its input");
        assert!(tail.len() <= READ_BYTES);
        if tail.is_empty() {
            return Self::default();
        }
        let bytes = Vec::from(tail);
        let credit = self.take(bytes.capacity());
        self.bytes.truncate(length);
        Self { bytes, credit: Some(Credit::Tail(credit)) }
    }

    /// Moves a completed message without copying its body. Only bytes read beside an HTTP
    /// upgrade can follow it: subsequent WebSocket reads stop at the current frame's end.
    pub(crate) fn message(&mut self, length: usize) -> Self {
        let mut message = core::mem::take(self);
        if message.bytes().len() > length {
            assert!(message.bytes().len() <= READ_BYTES);
            let (head, rest) =
                message.bytes.split_at_checked(length).expect("a message ends within its input");
            let body = Vec::from(head);
            self.bytes = Vec::from(rest);
            let body_charge = message.take(body.capacity());
            self.credit = message.credit.take().map(|credit| match credit {
                Credit::Complete(owner) | Credit::Tail(owner) => Credit::Tail(owner),
            });
            // The read-ahead allocation dies here. Retained tiny messages each own only
            // their exact body, while the tail retains the remaining completion allowance.
            let credit = Some(Credit::Tail(body_charge));
            return Self { bytes: body, credit };
        }
        message
    }

    /// Replacement growth is the only full-buffer overlap and stays inside the prepaid
    /// completion allowance. The old allocation dies before its old credit is released.
    pub(crate) fn append(&mut self, bytes: &[u8], maximum: usize) -> std::io::Result<()> {
        let length = self.bytes().len() + bytes.len();
        if length > maximum {
            // plainstyle-allow(io-error-constructor): a new variant would need mapping back to `InvalidData`.
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "RPC input exceeds its byte limit",
            ));
        }
        if length > self.bytes().capacity() {
            let capacity = self.capacity_for(length, maximum);
            let mut replacement = Vec::new();
            // plainstyle-allow(io-error-constructor): another wrapper would change the reservation error source.
            replacement.try_reserve_exact(capacity).map_err(std::io::Error::other)?;
            replacement.extend_from_slice(&self.bytes);
            self.bytes = replacement;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    /// Reads no byte and allocates nothing until this read has credit, and nothing more once
    /// `ready` says the connection ends. The bytes after `room` go to `beyond`.
    /// A full root pauses this future; the connection still polls its call, output and stop.
    #[expect(
        clippy::disallowed_types,
        reason = "the pause flag is a bool the admission future and the connection task share on one thread"
    )]
    pub(crate) async fn receive<Ready: FnMut(&mut Context<'_>) -> Poll<std::io::Result<bool>>>(
        &mut self,
        stream: &TcpStream,
        room: Room,
        beyond: &mut [u8],
        budgets: &Budgets,
        paused: &Cell<bool>,
        mut ready: Ready,
    ) -> std::io::Result<usize> {
        // Bound: wait for readiness after each WouldBlock until data, EOF, error or cancellation.
        loop {
            if !core::future::poll_fn(&mut ready).await? {
                return Ok(0);
            }
            let empty = self.bytes.is_empty();
            let admitted = {
                let mut admission = self.admit(budgets, room.credit, paused);
                match futures::poll!(&mut admission) {
                    Poll::Ready(admitted) => Some(admitted),
                    // Readiness outlasts the read that emptied the socket, and `peek` clears it.
                    // A connection that sent nothing must not wait before one that did.
                    Poll::Pending if empty => {
                        match futures::poll!(core::pin::pin!(stream.peek(&mut [0]))) {
                            Poll::Pending => None,
                            Poll::Ready(ended @ (Ok(0) | Err(_))) => return ended,
                            Poll::Ready(Ok(_)) => Some(admission.await),
                        }
                    }
                    Poll::Pending => Some(admission.await),
                }
            };
            let Some(admitted) = admitted else {
                *self = Self::default();
                paused.set(false);
                continue;
            };
            admitted?;
            match self.try_receive(stream, room.maximum, beyond) {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if self.bytes.is_empty() {
                        *self = Self::default();
                    }
                }
                result => return result,
            }
        }
    }

    /// Already admitted input has no wait state. A body that needs new credit owns its
    /// complete admission future in one allocation, absent from an idle session's task.
    #[expect(
        clippy::disallowed_types,
        reason = "the pause flag is a bool the admission future and the connection task share on one thread"
    )]
    pub(crate) fn admit(
        &mut self,
        budgets: &Budgets,
        allowance: usize,
        paused: &Cell<bool>,
    ) -> impl Future<Output = std::io::Result<()>> {
        if self.admitted(allowance) {
            paused.set(false);
            return futures::future::Either::Left(core::future::ready(Ok(())));
        }
        let admission = Box::write(Box::new_uninit(), async move {
            let own = match &mut self.credit {
                Some(Credit::Complete(owner)) => owner.bytes(),
                Some(Credit::Tail(owner)) => {
                    // Compaction is prepaid before the old allocation dies. Keep the compact
                    // allocation charged while cancellably growing its credit for a new body.
                    let length = self.bytes.len();
                    if self.bytes.capacity() != length {
                        assert!(self.bytes.capacity() + length <= owner.bytes());
                        let replacement = self.bytes.clone();
                        self.bytes = replacement;
                    }
                    owner.shrink(owner.bytes() - self.bytes.capacity());
                    owner.bytes()
                }
                None => {
                    assert_eq!(self.bytes, b"");
                    0
                }
            };
            let extra = allowance.checked_sub(own).expect("a completion covers its input");
            let mut owner = wait_admitted(paused, Receipt::wait(budgets, own, extra)).await?;
            if let Some(Credit::Complete(held) | Credit::Tail(held)) = self.credit.take() {
                owner.absorb(held);
            }
            self.credit = Some(Credit::Complete(owner));
            Ok(())
        });
        futures::future::Either::Right(Box::into_pin(admission))
    }

    /// Reads what has arrived without obtaining credit: its caller owns the completion credit.
    pub(crate) fn try_receive(
        &mut self,
        stream: &TcpStream,
        maximum: usize,
        beyond: &mut [u8],
    ) -> std::io::Result<usize> {
        let left = maximum.saturating_sub(self.bytes().len()).max(1);
        let mut bytes = [0; READ_BYTES];
        let bytes = bytes.get_mut(..left.min(READ_BYTES)).expect("room is within the read buffer");
        let beyond = if left <= READ_BYTES { beyond } else { &mut [] };
        let read = read_arrived(stream, &mut [IoSliceMut::new(bytes), IoSliceMut::new(beyond)])?;
        self.append(bytes.get(..read.min(bytes.len())).expect("a part of itself"), maximum)?;
        Ok(read)
    }

    fn capacity_for(&self, length: usize, maximum: usize) -> usize {
        let current = self.bytes.capacity();
        if length <= current {
            return current;
        }
        current.saturating_mul(2).max(length).min(maximum)
    }

    fn take(&mut self, bytes: usize) -> Receipt {
        let Some(Credit::Complete(owner) | Credit::Tail(owner)) = &mut self.credit else {
            unreachable!("an admitted input allocation")
        };
        owner.split(bytes)
    }
}

/// Admission observes allocation ownership, not a peer's write-half-close. Its caller owns
/// the incomplete-input deadline and shutdown; a pending call separately observes disconnect.
#[expect(
    clippy::disallowed_types,
    reason = "the pause flag is a bool the admission future and the connection task share on one thread"
)]
async fn wait_admitted<T, Waiting: Future<Output = Result<T, MemoryError>>>(
    paused: &Cell<bool>,
    waiting: Waiting,
) -> std::io::Result<T> {
    tokio::pin!(waiting);
    let granted = core::future::poll_fn(|context| {
        let result = waiting.as_mut().poll(context);
        if result.is_pending() {
            if !paused.replace(true) {
                context.waker().wake_by_ref();
            }
        } else {
            paused.set(false);
        }
        result
    });
    // plainstyle-allow(io-error-constructor): another wrapper would change the admission error source.
    granted.await.map_err(StoreError::from).map_err(std::io::Error::other)
}

/// A pending call ends on EOF even with queued unread bytes. Request admission must not use this
/// observer: a peer may finish writing its request and still await its answer. Tokio includes read-close
/// in priority readiness on Linux. TCP streams register no urgent data interest, so
/// ordinary pipelined input cannot wake this observer or hide the close.
pub(crate) async fn closed(stream: &TcpStream) -> std::io::Result<()> {
    cfg_select! {
        target_os = "linux" => {
            let _ = stream.ready(tokio::io::Interest::PRIORITY).await?;
            Ok(())
        }
        _ => {
            // Other platforms expose EOF only together with ordinary readability.
            // Bound: one readiness check per interval until EOF, error or the call ends.
            loop {
                if stream.ready(tokio::io::Interest::READABLE).await?.is_read_closed() {
                    return Ok(());
                }
                tokio::time::sleep(core::time::Duration::from_millis(100)).await;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    impl PartialEq<Vec<u8>> for Buffer {
        fn eq(&self, other: &Vec<u8>) -> bool {
            self.bytes == *other
        }
    }

    use shukuzo_core::memory::Budget;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;
    use crate::rpc::server::tests::budgets;

    #[tokio::test]
    async fn upgrade_read_ahead_obtains_websocket_credit_before_continuing() {
        let control_bytes = crate::rpc::server::websocket::CONTROL_INPUT_BYTES;
        assert!(completion(framing::HEAD_BYTES) >= 4 * READ_BYTES + OWNED_BYTES + control_bytes);
        let maximum = (15 << 20) + framing::HEAD_BYTES;
        assert_eq!(completion(maximum), 33_161_216);
        let allowance = websocket_completion(maximum);
        assert_eq!(allowance, 65_454_080);
        let root = Arc::new(Budget::try_new(allowance + control_bytes).unwrap());
        let budgets = budgets(Arc::clone(&root));
        let paused = Cell::new(false);
        let mut input = Buffer::default();
        input.admit(&budgets, completion(maximum), &paused).await.unwrap();
        input.append(&[0; READ_BYTES], maximum).unwrap();
        let control = input.control(control_bytes);
        assert!(
            !input.admitted(allowance),
            "HTTP credit cannot authorize a continued WebSocket body"
        );
        input.admit(&budgets, allowance, &paused).await.unwrap();
        assert_eq!(root.remaining(), 0);
        let work = input.workspace(websocket_workspace(READ_BYTES));
        input.seal(0);
        assert_eq!(root.remaining(), allowance - READ_BYTES - work.bytes());
        drop(input);
        drop(work);
        drop(control);
        assert_eq!(root.remaining(), allowance + control_bytes);
    }

    #[tokio::test]
    async fn stale_readiness_admits_no_credit_for_an_empty_queue() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).await.unwrap();
        let (mut stream, _) = listener.accept().await.unwrap();
        client.write_all(b"x").await.unwrap();
        let _ = stream.read_exact(&mut [0]).await.unwrap();
        // A successful read leaves readable readiness cached. Only a WouldBlock probe
        // clears it; that stale event must not admit the next request's completion credit.
        let root = Arc::new(Budget::try_new(1024).unwrap());
        let held = root.charge(1024).unwrap();
        let mut input = Buffer::default();
        let paused = Cell::new(false);
        let budgets = budgets(Arc::clone(&root));
        let room = Room { maximum: 32, credit: 1024 };
        {
            let receiving =
                input.receive(&stream, room, &mut [], &budgets, &paused, |cx| ready(&stream, cx));
            let mut receiving = core::pin::pin!(receiving);
            assert!(futures::poll!(receiving.as_mut()).is_pending());
            assert_eq!(root.waiting(), 0);
            assert!(!paused.get());
            drop(held);
            assert_eq!(root.remaining(), 1024);
        }
        assert_eq!(input.bytes().capacity(), 0);
    }

    #[tokio::test]
    async fn requests_leave_an_answer_its_room() {
        let root = Arc::new(Budget::try_new(100).unwrap());
        let inputs = Arc::new(Budget::try_new(60).unwrap());
        let budgets = Budgets { root: Arc::clone(&root), inputs };
        let (mut slow, mut next) = (Buffer::default(), Buffer::default());
        let (paused, waits) = (Cell::new(false), Cell::new(false));
        slow.admit(&budgets, 50, &paused).await.unwrap();
        let mut waiting = next.admit(&budgets, 20, &waits);
        assert!(futures::poll!(&mut waiting).is_pending());
        assert!(waits.get());
        drop(root.charge(50).unwrap());
        slow.admit(&budgets, 60, &paused).await.unwrap();
        // The body goes with its message, and its room with it.
        slow.append(&[0; 10], 10).unwrap();
        let work = slow.workspace(35);
        let mut message = slow.message(10);
        message.seal(0);
        assert!(futures::poll!(&mut waiting).is_pending());
        drop(work);
        waiting.await.unwrap();
        assert_eq!((root.remaining(), budgets.inputs.remaining()), (70, 30));
        drop((message, next));
        assert_eq!((root.remaining(), budgets.inputs.remaining()), (100, 60));
    }

    #[tokio::test]
    async fn completion_credit_covers_replacement_and_the_sdks_owned_parameters() {
        let maximum = (15 << 20) + framing::HEAD_BYTES;
        let allowance = completion(maximum);
        let root = Arc::new(Budget::try_new(allowance).unwrap());
        let mut input = Buffer::default();
        input.admit(&budgets(Arc::clone(&root)), allowance, &Cell::new(false)).await.unwrap();
        // The sender's bytes predate the measurement and stay live throughout it.
        let source = vec![b'x'; maximum];
        let before = shukuzo_test_utils::allocations::thread().unwrap();
        let measured = shukuzo_test_utils::allocations::peak(READ_BYTES);
        for piece in source.chunks(READ_BYTES) {
            input.append(piece, maximum).unwrap();
        }
        let parameters =
            jsonrpsee::types::Params::new(Some(core::str::from_utf8(input.bytes()).unwrap()))
                .into_owned();
        assert_eq!(parameters.len_bytes(), maximum);
        let calls = shukuzo_test_utils::allocations::thread().unwrap().since(before);
        // Twelve receive allocations (8 KiB through 8 MiB, then Q) and the SDK copy. An
        // unnecessary receive clone increases this count even if it dies before the peak.
        assert_eq!(calls.allocations, 13);
        assert_eq!(measured.bytes(), 2 * maximum);
        assert!(measured.bytes() <= allowance);
        assert_eq!(root.remaining(), 0);
        drop(parameters);
        drop(input);
        assert_eq!(measured.live(), 0);
        assert_eq!(root.remaining(), allowance);
    }
}
