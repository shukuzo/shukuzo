//! Input allocations retain their node-wide completion credit until their last owner ends.

#[expect(
    clippy::disallowed_types,
    reason = "the pause flag is a bool the admission future and the connection task share on one thread"
)]
use core::cell::Cell;
use core::task::{Context, Poll};
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_store::StoreError;
use tokio::net::TcpStream;

use crate::rpc::server::framing;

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

pub(crate) fn poll_peek(stream: &TcpStream, cx: &mut Context<'_>) -> Poll<std::io::Result<usize>> {
    let mut byte = [0];
    stream.poll_peek(cx, &mut tokio::io::ReadBuf::new(&mut byte))
}

#[derive(Debug)]
enum Credit {
    Complete(Arc<Charge>),
    /// Retained input whose next receive needs its protocol's completion credit.
    Tail(Arc<Charge>),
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
    pub(crate) fn control(&mut self, bytes: usize) -> Charge {
        let control = self.take(bytes);
        let owner = match self.credit.take().expect("the upgrade's input credit") {
            Credit::Complete(owner) | Credit::Tail(owner) => owner,
        };
        // Tiny complete frames in the upgrade's one-receive read-ahead fit HTTP's fixed
        // room. Continuing a message must first obtain WebSocket's four-buffer allowance.
        self.credit = Some(Credit::Tail(owner));
        control
    }

    pub(crate) fn workspace(&mut self, bytes: usize) -> Arc<Charge> {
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
        let charge = Arc::get_mut(&mut owner).expect("one completed receive allocation owner");
        charge.shrink(
            charge.bytes().checked_sub(retained).expect("prepaid allocation and compaction"),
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
        Self { bytes, credit: Some(Credit::Tail(Arc::new(credit))) }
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
            return Self { bytes: body, credit: Some(Credit::Tail(Arc::new(body_charge))) };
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

    /// Reads no byte and allocates nothing until this read has credit.
    /// A full root pauses this future; the connection still polls its call, output and stop.
    #[expect(
        clippy::disallowed_types,
        reason = "the pause flag is a bool the admission future and the connection task share on one thread"
    )]
    pub(crate) async fn receive<Peek: FnMut(&mut Context<'_>) -> Poll<std::io::Result<usize>>>(
        &mut self,
        stream: &TcpStream,
        maximum: usize,
        root: &Arc<Budget>,
        allowance: usize,
        paused: &Cell<bool>,
        peek: Peek,
    ) -> std::io::Result<usize> {
        if core::future::poll_fn(peek).await? == 0 {
            return Ok(0);
        }
        self.admit(root, allowance, paused).await?;
        paused.set(false);
        // Bound: wait for readiness after each WouldBlock until data, EOF, error or cancellation.
        loop {
            match self.try_receive(stream, maximum) {
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    core::future::poll_fn(|context| stream.poll_read_ready(context)).await?;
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
        root: &Arc<Budget>,
        allowance: usize,
        paused: &Cell<bool>,
    ) -> impl Future<Output = std::io::Result<()>> {
        if self.admitted(allowance) {
            paused.set(false);
            return futures::future::Either::Left(core::future::ready(Ok(())));
        }
        let admission = Box::write(Box::new_uninit(), async move {
            match &mut self.credit {
                Some(Credit::Complete(owner)) => {
                    let charge = Arc::get_mut(owner).expect("one growing receive allocation");
                    wait_admitted(paused, charge.grow_wait(allowance - charge.bytes())).await?;
                }
                Some(Credit::Tail(owner)) => {
                    // Compaction is prepaid before the old allocation dies. Keep the compact
                    // allocation charged while cancellably growing its credit for a new body.
                    let charge = Arc::get_mut(owner).expect("the next input owns its allocation");
                    let length = self.bytes.len();
                    if self.bytes.capacity() != length {
                        assert!(self.bytes.capacity() + length <= charge.bytes());
                        let replacement = self.bytes.clone();
                        self.bytes = replacement;
                    }
                    charge.shrink(charge.bytes() - self.bytes.capacity());
                    let extra = allowance
                        .checked_sub(charge.bytes())
                        .expect("a completion covers its input");
                    wait_admitted(paused, charge.grow_wait(extra)).await?;
                    let Credit::Tail(grown) =
                        self.credit.take().expect("a tail credit holds its allocation")
                    else {
                        unreachable!("the credit was a tail before its growth")
                    };
                    self.credit = Some(Credit::Complete(grown));
                }
                None => {
                    assert_eq!(self.bytes, b"");
                    let charge = wait_admitted(paused, root.charge_wait(allowance)).await?;
                    self.credit = Some(Credit::Complete(Arc::new(charge)));
                }
            }
            paused.set(false);
            Ok(())
        });
        futures::future::Either::Right(Box::into_pin(admission))
    }

    /// The one immediate drain used when answering an HTTP method without waiting for its body.
    /// Its header already owns completion credit; this path never obtains another allocation account.
    pub(crate) fn try_receive(
        &mut self,
        stream: &TcpStream,
        maximum: usize,
    ) -> std::io::Result<usize> {
        let room = maximum.saturating_sub(self.bytes().len()).min(READ_BYTES);
        let mut bytes = [0; READ_BYTES];
        let read = stream
            .try_read(bytes.get_mut(..room.max(1)).expect("room is within the read buffer"))?;
        self.append(bytes.get(..read).expect("a read fits its buffer"), maximum)?;
        Ok(read)
    }

    fn capacity_for(&self, length: usize, maximum: usize) -> usize {
        let current = self.bytes.capacity();
        if length <= current {
            return current;
        }
        current.saturating_mul(2).max(length).min(maximum)
    }

    fn take(&mut self, bytes: usize) -> Charge {
        let Some(Credit::Complete(owner) | Credit::Tail(owner)) = &mut self.credit else {
            unreachable!("an admitted input allocation")
        };
        Arc::get_mut(owner).expect("one receive allocation owner before its handoff").split(bytes)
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

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    #[tokio::test]
    async fn upgrade_read_ahead_obtains_websocket_credit_before_continuing() {
        assert!(completion(framing::HEAD_BYTES) >= 4 * READ_BYTES + OWNED_BYTES + 139);
        let maximum = (15 << 20) + framing::HEAD_BYTES;
        assert_eq!(completion(maximum), 33_161_216);
        let allowance = websocket_completion(maximum);
        assert_eq!(allowance, 65_454_080);
        let root = Arc::new(Budget::try_new(allowance + 139).unwrap());
        let mut input = Buffer {
            bytes: Vec::new(),
            credit: Some(Credit::Complete(Arc::new(root.charge(completion(maximum)).unwrap()))),
        };
        input.append(&[0; READ_BYTES], maximum).unwrap();
        let control = input.control(139);
        assert!(
            !input.admitted(allowance),
            "HTTP credit cannot authorize a continued WebSocket body"
        );
        let paused = Cell::new(false);
        input.admit(&root, allowance, &paused).await.unwrap();
        assert_eq!(root.remaining(), 0);
        let work = input.workspace(websocket_workspace(READ_BYTES));
        input.seal(0);
        assert_eq!(root.remaining(), allowance - READ_BYTES - work.bytes());
        drop(input);
        drop(work);
        drop(control);
        assert_eq!(root.remaining(), allowance + 139);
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
        let mut input = Buffer::default();
        let paused = Cell::new(false);
        {
            let receiving =
                input.receive(&stream, 32, &root, 1024, &paused, |cx| poll_peek(&stream, cx));
            let mut receiving = core::pin::pin!(receiving);
            assert!(futures::poll!(receiving.as_mut()).is_pending());
            assert_eq!(root.remaining(), 1024);
            assert_eq!(root.waiting(), 0);
        }
        assert_eq!(input.bytes().capacity(), 0);
    }

    #[test]
    fn completion_credit_covers_replacement_and_the_sdks_owned_parameters() {
        let maximum = (15 << 20) + framing::HEAD_BYTES;
        let allowance = completion(maximum);
        let root = Arc::new(Budget::try_new(allowance).unwrap());
        let mut input = Buffer {
            bytes: Vec::new(),
            credit: Some(Credit::Complete(Arc::new(root.charge(allowance).unwrap()))),
        };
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
        eprintln!(
            "completion credit: peak {} bytes, allowance {allowance}, receive/SDK allocations {}",
            measured.bytes(),
            calls.allocations
        );
    }
}
