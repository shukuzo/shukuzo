//! The serving process's sockets on which the node lends it query workers.

use core::fmt;
use core::pin::pin;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode as _};
use parking_lot::Mutex;
use shukuzo_store::frame::{self, FrameError};
use tokio::io::AsyncWriteExt as _;
use tokio::net::UnixStream;
use tokio::net::unix::{ReadHalf, WriteHalf};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot};

use crate::boundary::wire::{FlightEnding, FlightExecReply, FlightExecRequest, Request, WireError};
use crate::boundary::{self, BoundaryError, OnFatal};

/// Sockets to the node that carry one statement each at a time.
pub struct FlightLanes {
    /// One permit for each lane. A statement holds it until the node has let go of its worker.
    places: Arc<Semaphore>,
    idle: Mutex<Vec<UnixStream>>,
    on_fatal: OnFatal,
}

/// The worker that the node lent one statement. Dropping it cancels the statement.
#[derive(Debug)]
pub struct FlightLease {
    /// The block the statement reads.
    pub head: (u32, sp_core::H256),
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
        self.0.await.unwrap_or(Err(BoundaryError::Frame(FrameError::Closed)))
    }
}

impl fmt::Debug for FlightLanes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightLanes").field("places", &self.places).finish_non_exhaustive()
    }
}

impl FlightLanes {
    /// Registers `sockets`, of which there is at least one, with the current runtime.
    ///
    /// A lane that fails closes them all and calls `on_fatal`.
    pub fn try_new(
        sockets: Vec<std::os::unix::net::UnixStream>,
        on_fatal: OnFatal,
    ) -> Result<Self, BoundaryError> {
        if sockets.is_empty() {
            return Err(BoundaryError::Frame(FrameError::Closed));
        }
        let idle: Result<Vec<_>, _> = sockets.into_iter().map(registered).collect();
        let idle = idle?;
        Ok(Self { places: Arc::new(Semaphore::new(idle.len())), idle: Mutex::new(idle), on_fatal })
    }

    /// Waits for an idle lane.
    pub async fn place(&self) -> Result<OwnedSemaphorePermit, BoundaryError> {
        Arc::clone(&self.places)
            .acquire_owned()
            .await
            .map_err(|_closed| BoundaryError::Frame(FrameError::Closed))
    }

    /// Asks the node for a worker. Dropping the call cancels the statement.
    pub async fn open(
        self: &Arc<Self>,
        place: OwnedSemaphorePermit,
        request: &FlightExecRequest,
    ) -> Result<FlightLease, BoundaryError> {
        let (opened, lease) = oneshot::channel();
        let request = Request::FlightExec(*request).encode();
        drop(tokio::spawn(follow(Arc::clone(self), place, request, opened)));
        lease.await.unwrap_or(Err(BoundaryError::Frame(FrameError::Closed)))
    }
}

/// Follows one statement to the node's last word on it, whether or not its caller waits.
async fn follow(
    lanes: Arc<FlightLanes>,
    place: OwnedSemaphorePermit,
    request: Vec<u8>,
    opened: oneshot::Sender<Result<FlightLease, BoundaryError>>,
) {
    let mut lane = lanes.idle.lock().pop().expect("each place has an idle lane");
    match exchange(&mut lane, &request, opened).await {
        Ok(()) => lanes.idle.lock().push(lane),
        Err(error) => {
            lanes.places.close();
            (lanes.on_fatal)(&BoundaryError::Frame(error));
        }
    }
    drop(place);
}

fn registered(socket: std::os::unix::net::UnixStream) -> Result<UnixStream, FrameError> {
    socket.set_nonblocking(true).map_err(FrameError::from_io)?;
    UnixStream::from_std(socket).map_err(FrameError::from_io)
}

async fn exchange(
    lane: &mut UnixStream,
    request: &[u8],
    mut opened: oneshot::Sender<Result<FlightLease, BoundaryError>>,
) -> Result<(), FrameError> {
    let (mut replies, mut requests) = lane.split();
    frame::write_request_async(&mut requests, request, boundary::MAX_REQUEST_BYTES).await?;
    let head = match answer(&mut replies, &mut requests, &mut opened).await? {
        Ok(FlightExecReply { head }) => head,
        Err(error) => {
            // reason: nobody waits for a cancelled statement.
            opened.send(Err(BoundaryError::Remote(error))).unwrap_or(());
            return Ok(());
        }
    };
    let received = frame::receive_descriptor_async(replies.as_ref())
        .await
        .and_then(|worker| registered(std::os::unix::net::UnixStream::from(worker)));
    let (mut ended, ending) = oneshot::channel();
    let lease = match received {
        Ok(worker) => Ok(FlightLease { head, worker, ending: FlightOutcome(ending) }),
        Err(FrameError::Io(error)) if crate::listener::is_descriptor_exhaustion(&error) => {
            // The statement has nobody who reads it, and is cancelled.
            drop(ending);
            Err(BoundaryError::Frame(FrameError::Io(error)))
        }
        Err(error) => return Err(error),
    };
    // A lease that nobody takes is dropped here, which cancels its statement.
    drop(opened.send(lease));
    let last = answer(&mut replies, &mut requests, &mut ended).await?;
    // reason: nobody waits for the end of a cancelled statement.
    ended.send(last.map_err(BoundaryError::Remote)).unwrap_or(());
    Ok(())
}

/// Reads the node's next answer. The statement is cancelled once `asked` has nobody left.
async fn answer<T: Decode, W>(
    replies: &mut ReadHalf<'_>,
    requests: &mut WriteHalf<'_>,
    asked: &mut oneshot::Sender<W>,
) -> Result<Result<T, WireError>, FrameError> {
    let mut reply = pin!(frame::read_raw_async(replies));
    let raw = tokio::select! {
        biased;
        raw = &mut reply => raw?,
        () = asked.closed() => {
            requests.write_all(&boundary::FLIGHT_CANCEL_PREFIX).await.map_err(FrameError::from_io)?;
            reply.await?
        }
    };
    match raw {
        Ok(bytes) => frame::decode_reply(&bytes).map(Ok),
        Err(bytes) => frame::decode_error(&bytes).map(Err),
    }
}
