//! Stateless Unix-socket boundary transport, CPU-derived FIFO lanes, Flight leases, and operator gate.

use core::fmt;
use core::num::NonZero;
use core::time::Duration;
use std::collections::VecDeque;
use std::io::Write;
use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode as _};
use parking_lot::{Condvar, Mutex};
use shukuzo_core::memory::Charge;
use shukuzo_store::chain;
use shukuzo_store::frame::{self, FrameError, Frames, Wire};
use sp_core::crypto::Zeroize as _;

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
pub mod wire;

pub mod flight;
pub(crate) mod server;

#[cfg(test)]
mod tests;

/// Maximum wire frame size including its 4-byte length/flag prefix.
pub const FRAME_BYTES: usize = frame::FRAME_BYTES;

/// Node per-call allowance for reply payloads.
pub const CALL_BYTES: usize = frame::CALL_BYTES;

/// Maximum wire request payload size in bytes, derived from `cli::RPC_MAX_REQUEST_MEGABYTES`.
pub const MAX_REQUEST_BYTES: usize =
    crate::cast::widen_u32_to_usize(crate::cli::RPC_MAX_REQUEST_MEGABYTES) << 20;

/// Stock `STORAGE_KEYS_PAGED_MAX_COUNT` (`crates/node/src/rpc/keys.rs`).
///
/// Shared as the bound for `StatePage` key pages, `ChainEvents` pages, and the `RemoteBlockchain`
/// header-metadata LRU.
pub const PAGE: usize = crate::cast::widen_u32_to_usize(crate::rpc::keys::PAGE);

/// Where the first request of a scan over the blocks `first..=last` ends. The node reads every file
/// of a request's range before it answers, so each request stays inside one.
pub(crate) fn step_end(first: u32, last: u32) -> u32 {
    last.min(first | (chain::DEFAULT_BLOCKS_PER_FILE.get() - 1))
}

/// Zero-length prefix written on a leased Flight socket to cancel a queued or running statement.
///
/// Every SCALE-encoded `wire::Request` has length `>= 1`, so `0_u32` is disjoint from requests.
/// The node's async Flight-lane request reader skips zero-length prefixes between `FlightExec`
/// requests so a stray cancel arriving after Reply 2 never trips `FrameError::Malformed`.
pub const FLIGHT_CANCEL_PREFIX: [u8; frame::PREFIX_BYTES] = 0_u32.to_le_bytes();

/// Node-side operator policy derived from `--rpc-methods`, enforcing the server's unsafe ceiling.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnsafeGate {
    /// Operator configuration allows unsafe RPC methods.
    Allow,
    /// Operator configuration rejects unsafe RPC methods.
    Deny,
}

/// Request/reply concurrency lane for non-leased boundary operations (`Operation` and `StateForm`).
///
/// Leased Flight SQL statements use lanes of their own, [`flight::FlightLanes`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CallLane {
    /// Pure read-only store, chain-log, and pool-snapshot calls (bounded by `cpus`).
    Fast,
    /// Short control, mutation, keystore, network, and non-waiting `StateForm` calls (bounded by `serving_width(cpus)`).
    Control,
}

/// CPU- and worker-limit-derived socket counts across the three isolated boundary lanes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneCounts {
    /// Read-only fast-path sockets (`cpus`, matching stock's one Tokio worker per core).
    pub fast: NonZero<usize>,
    /// Short control sockets (`rpc::serving_width(cpus)`).
    pub control: NonZero<usize>,
    /// Dedicated Flight SQL lease sockets (`workers::pool::Limits::max_workers()`, `0` when SQL is off).
    pub flight: usize,
}

impl LaneCounts {
    /// Derives Fast and Control lane widths from `cpus`, paired with an explicit `flight` worker width.
    pub fn from_cpus(cpus: NonZero<usize>, flight: usize) -> Self {
        Self { fast: cpus, control: crate::rpc::serving_width(cpus), flight }
    }
}

/// Unified error returned by boundary client calls and read-only remote surfaces.
#[derive(Debug)]
pub enum BoundaryError {
    /// The statement ran for longer than a block, and another client waited as long for a worker.
    Ended {
        /// How long the statement ran.
        ran: Duration,
        /// How long the other client had waited.
        waited: Duration,
    },
    /// Framing, transport, admission, or SCALE codec failure.
    Frame(FrameError),
    /// A write operation was attempted against the read-only serving-process view.
    ReadOnly,
    /// The node returned a structured wire error in an `ERROR` frame.
    Remote(wire::WireError),
    /// Operation is unsupported on the read-only remote surface.
    Unsupported,
}

impl BoundaryError {
    pub(crate) fn to_blockchain_error(&self) -> sp_blockchain::Error {
        match self {
            Self::Remote(wire::WireError::Blockchain(error)) => error.clone().into_sdk_error(),
            Self::Remote(wire::WireError::StateDiscarded { hash }) => {
                sp_blockchain::Error::UnknownBlock(format!("State already discarded for {hash:?}"))
            }
            Self::Frame(error) => sp_blockchain::Error::Backend(format!("{error}")),
            Self::ReadOnly => sp_blockchain::Error::Backend(String::from("read-only backend")),
            Self::Remote(error) => sp_blockchain::Error::Backend(format!("{error}")),
            Self::Ended { ran: _, waited: _ } => sp_blockchain::Error::Backend(format!("{self}")),
            Self::Unsupported => {
                sp_blockchain::Error::Backend(String::from("unsupported remote operation"))
            }
        }
    }

    /// Converts this boundary error into an `sp_blockchain::Error` preserving stock error variants.
    pub fn into_blockchain_error(self) -> sp_blockchain::Error {
        self.to_blockchain_error()
    }
}

impl fmt::Display for BoundaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frame(error) => write!(f, "boundary transport failed: {error}"),
            Self::ReadOnly => f.write_str("write operation rejected on read-only remote view"),
            Self::Remote(error) => write!(f, "{error}"),
            Self::Unsupported => f.write_str("operation is unsupported on remote client"),
            Self::Ended { ran, waited } => write!(
                f,
                "query ended after {} s for a client that had waited {} s for a query worker, try it again",
                ran.as_secs(),
                waited.as_secs()
            ),
        }
    }
}

impl core::error::Error for BoundaryError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Frame(error) => Some(error),
            Self::Remote(error) => Some(error),
            Self::ReadOnly | Self::Unsupported | Self::Ended { ran: _, waited: _ } => None,
        }
    }
}

impl From<FrameError> for BoundaryError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

/// Reads and SCALE-decodes one boundary `wire::Request` from `socket` under `charge`.
///
/// Returns `Ok(None)` on clean EOF. Any `Err` leaves the socket unsynchronized and the caller
/// must close the connection.
pub fn read_request(
    socket: &UnixStream,
    charge: &mut Charge,
) -> Result<Option<wire::Request>, FrameError> {
    frame::read_request(socket, MAX_REQUEST_BYTES, charge)
}

/// Writes Reply 1 of a leased `FlightExec` call: `FlightExecReply` + worker `UnixStream` FD on `Ok`,
/// or an error frame with no FD (e.g. `WireError::EmptyPublication` or `WireError::FlightCancelled`).
pub fn reply_flight_open<S: Write + std::os::fd::AsFd>(
    frames: &mut Frames<S>,
    outcome: Result<(&wire::FlightExecReply, BorrowedFd<'_>), &wire::WireError>,
) -> Result<(), FrameError> {
    match outcome {
        Ok((reply, worker_fd)) => {
            reply.encode_to(frames);
            frames.finish_streamed::<wire::WireError>(Ok(()))?;
            frames.send_descriptor(worker_fd)
        }
        Err(error) => frames.finish_streamed(Err(error)),
    }
}

/// Writes Reply 2 (`FlightEnding`) of a leased `FlightExec` call after the worker terminates or cancels.
pub fn reply_flight_ending<S: Write>(
    frames: &mut Frames<S>,
    ending: &wire::FlightEnding,
) -> Result<(), FrameError> {
    ending.encode_to(frames);
    frames.finish_streamed::<wire::WireError>(Ok(()))
}

/// Hook invoked when a trusted local boundary wire or shared page fails, so the serving process
/// terminates cleanly for supervisor respawn instead of running as a degraded zombie.
pub type OnFatal = Arc<dyn Fn(&BoundaryError) + Send + Sync>;

/// Object-safe raw transport underneath `BoundaryClient`.
pub trait BoundaryTransport: Send + Sync {
    /// Sends one SCALE-encoded `wire::Request` on `lane` and returns raw reply bytes (no FD).
    fn exchange(&self, encoded_request: &[u8], lane: CallLane) -> Result<Vec<u8>, BoundaryError>;

    /// Sends one SCALE-encoded descriptor `wire::Request` on `lane`, always returning reply bytes + FD on `Ok`.
    fn exchange_with_fd(
        &self,
        encoded_request: &[u8],
        lane: CallLane,
    ) -> Result<(Vec<u8>, OwnedFd), BoundaryError>;

    /// Marks the boundary transport fatally broken (for example after a corrupt reply frame).
    fn notify_fatal(&self, error: &BoundaryError);
}

struct Waiter {
    wire: Option<Wire>,
    ready: bool,
}

struct LaneSlots {
    idle: Vec<Wire>,
    waiters: VecDeque<Arc<(Mutex<Waiter>, Condvar)>>,
    closed: bool,
}

struct Lane {
    slots: Mutex<LaneSlots>,
    on_fatal: OnFatal,
}

impl fmt::Debug for Lane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lane").finish_non_exhaustive()
    }
}

impl Lane {
    fn try_new(sockets: Vec<UnixStream>, on_fatal: OnFatal) -> Result<Arc<Self>, BoundaryError> {
        if sockets.is_empty() {
            return Err(BoundaryError::Frame(FrameError::Closed));
        }
        let idle = sockets.into_iter().map(Wire::new).collect();
        Ok(Arc::new(Self {
            slots: Mutex::new(LaneSlots { idle, waiters: VecDeque::new(), closed: false }),
            on_fatal,
        }))
    }

    fn take_idle(self: &Arc<Self>, slots: &mut LaneSlots) -> Result<Option<Lease>, BoundaryError> {
        if slots.closed {
            return Err(BoundaryError::Frame(FrameError::Closed));
        }
        if let Some(wire) = slots.idle.pop() {
            assert!(
                slots.waiters.is_empty(),
                "idle boundary sockets never coexist with queued waiters"
            );
            return Ok(Some(Lease { lane: Arc::clone(self), wire: Some(wire) }));
        }
        Ok(None)
    }

    fn checkout(self: &Arc<Self>) -> Result<Lease, BoundaryError> {
        let idle = {
            let mut slots = self.slots.lock();
            self.take_idle(&mut slots)?
        };
        if let Some(lease) = idle {
            return Ok(lease);
        }
        let ticket = Arc::new((Mutex::new(Waiter { wire: None, ready: false }), Condvar::new()));
        let retry_idle = {
            let mut slots = self.slots.lock();
            let taken = self.take_idle(&mut slots)?;
            match taken {
                Some(lease) => Some(lease),
                None => {
                    slots.waiters.push_back(Arc::clone(&ticket));
                    None
                }
            }
        };
        if let Some(lease) = retry_idle {
            return Ok(lease);
        }
        let mut waiter = ticket.0.lock();
        // Bound: woken by FIFO direct handoff in `release` or lane closure in `fail`.
        while !waiter.ready {
            ticket.1.wait(&mut waiter);
        }
        let wire = waiter.wire.take().ok_or(BoundaryError::Frame(FrameError::Closed))?;
        Ok(Lease { lane: Arc::clone(self), wire: Some(wire) })
    }

    /// Hands `wire` directly to the oldest FIFO waiter, preventing barging starvation on 1 core.
    fn release(&self, wire: Wire) {
        let mut slots = self.slots.lock();
        if slots.closed {
            return;
        }
        if let Some(oldest) = slots.waiters.pop_front() {
            let mut waiter = oldest.0.lock();
            waiter.wire = Some(wire);
            waiter.ready = true;
            let _ = oldest.1.notify_one();
        } else {
            slots.idle.push(wire);
        }
    }

    fn close_all(&self) {
        let mut slots = self.slots.lock();
        slots.closed = true;
        slots.idle.clear();
        // Bound: drains every currently queued waiter once.
        while let Some(oldest) = slots.waiters.pop_front() {
            let mut waiter = oldest.0.lock();
            waiter.ready = true;
            let _ = oldest.1.notify_one();
        }
    }

    fn fail(&self, error: FrameError) -> BoundaryError {
        self.close_all();
        let boundary_error = BoundaryError::Frame(error);
        (self.on_fatal)(&boundary_error);
        boundary_error
    }
}

/// Checked-out `Wire` that returns to its lane ONLY via explicit `release`.
#[clippy::has_significant_drop]
struct Lease {
    lane: Arc<Lane>,
    wire: Option<Wire>,
}

impl Lease {
    fn wire(&self) -> &Wire {
        self.wire.as_ref().expect("boundary lease holds wire until released")
    }

    fn wire_mut(&mut self) -> &mut Wire {
        self.wire.as_mut().expect("boundary lease holds wire until released")
    }

    fn release(mut self) {
        if let Some(wire) = self.wire.take() {
            self.lane.release(wire);
        }
    }

    fn fail(mut self, error: FrameError) -> BoundaryError {
        let _ = self.wire.take();
        self.lane.fail(error)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.wire.take().is_some() {
            let _ = self.lane.fail(FrameError::Closed);
        }
    }
}

/// Two-lane FIFO boundary socket pool isolating fast reads from short control calls.
#[derive(Debug)]
pub struct BoundaryPool {
    fast: Arc<Lane>,
    control: Arc<Lane>,
}

impl BoundaryPool {
    /// Creates a boundary pool from non-empty `fast` and `control` stream sets.
    ///
    /// Any trusted-wire `FrameError` closes the lane and invokes `on_fatal` so the serving process
    /// exits for supervisor respawn instead of running degraded.
    pub fn try_new(
        fast: Vec<UnixStream>,
        control: Vec<UnixStream>,
        on_fatal: OnFatal,
    ) -> Result<Self, BoundaryError> {
        Ok(Self {
            fast: Lane::try_new(fast, Arc::clone(&on_fatal))?,
            control: Lane::try_new(control, on_fatal)?,
        })
    }

    /// Closes every idle socket across all lanes without invoking `on_fatal`.
    pub fn close_all(&self) {
        self.fast.close_all();
        self.control.close_all();
    }

    fn select_call_lane(&self, lane: CallLane) -> &Arc<Lane> {
        match lane {
            CallLane::Fast => &self.fast,
            CallLane::Control => &self.control,
        }
    }

    fn exchange_inner(
        &self,
        encoded_request: &[u8],
        lane: CallLane,
    ) -> Result<(Lease, Vec<u8>), BoundaryError> {
        frame::check_request_len(encoded_request.len(), MAX_REQUEST_BYTES)?;
        let mut lease = self.select_call_lane(lane).checkout()?;
        let raw = match lease.wire_mut().exchange_raw(encoded_request, MAX_REQUEST_BYTES) {
            Ok(raw) => raw,
            Err(error) => return Err(lease.fail(error)),
        };
        match raw {
            Ok(bytes) => Ok((lease, bytes)),
            Err(error_bytes) => match frame::decode_error(&error_bytes) {
                Ok(remote) => {
                    lease.release();
                    Err(BoundaryError::Remote(remote))
                }
                Err(error) => Err(lease.fail(error)),
            },
        }
    }
}

impl BoundaryTransport for BoundaryPool {
    fn exchange(&self, encoded_request: &[u8], lane: CallLane) -> Result<Vec<u8>, BoundaryError> {
        let (lease, bytes) = self.exchange_inner(encoded_request, lane)?;
        lease.release();
        Ok(bytes)
    }

    fn exchange_with_fd(
        &self,
        encoded_request: &[u8],
        lane: CallLane,
    ) -> Result<(Vec<u8>, OwnedFd), BoundaryError> {
        let (lease, bytes) = self.exchange_inner(encoded_request, lane)?;
        let passed = match lease.wire().receive_descriptor() {
            Ok(fd) => fd,
            Err(FrameError::Io(io_error))
                if crate::listener::is_descriptor_exhaustion(&io_error) =>
            {
                lease.release();
                return Err(BoundaryError::Frame(FrameError::Io(io_error)));
            }
            Err(error) => return Err(lease.fail(error)),
        };
        lease.release();
        Ok((bytes, passed))
    }

    fn notify_fatal(&self, error: &BoundaryError) {
        self.close_all();
        (self.fast.on_fatal)(error);
    }
}

/// Typed boundary client shared across every remote surface in the serving process.
#[derive(Clone)]
pub struct BoundaryClient {
    transport: Arc<dyn BoundaryTransport>,
}

impl BoundaryClient {
    /// Creates a boundary client backed by `transport`.
    pub const fn new(transport: Arc<dyn BoundaryTransport>) -> Self {
        Self { transport }
    }

    /// Executes one non-descriptor boundary operation on its assigned lane and decodes its reply.
    ///
    /// Descriptor operations (`StateFormRequest`) and Flight leases (`FlightExecRequest`) do not
    /// implement `Operation`, so calling `BoundaryClient::call` on them is rejected at compile time:
    ///
    /// ```compile_fail,E0277
    /// use shukuzo_node::boundary::BoundaryClient;
    /// use shukuzo_node::boundary::wire::StateFormRequest;
    ///
    /// fn must_not_compile(client: &BoundaryClient) {
    ///     let _ = client.call(StateFormRequest { code_hash: [0; 32] });
    /// }
    /// ```
    pub fn call<Op: wire::Operation>(&self, op: Op) -> Result<Op::Reply, BoundaryError> {
        let request = (Op::REQUEST)(op);
        let zeroize_wire = matches!(request, wire::Request::ServiceCall(_));
        let mut encoded = request.encode();
        drop(request);
        let exchanged = self.transport.exchange(&encoded, Op::LANE);
        if zeroize_wire {
            encoded.zeroize();
        }
        let bytes = exchanged?;
        self.decode_reply(&bytes)
    }

    /// Runs one non-descriptor boundary operation on the blocking offload pool.
    pub(crate) async fn call_blocking<Op: wire::Operation + Send + 'static>(
        &self,
        op: Op,
    ) -> Result<Op::Reply, BoundaryError>
    where
        Op::Reply: Send + 'static,
    {
        let client = self.clone();
        crate::blocking::run(move || client.call(op))
            .await
            .map_err(|_join| BoundaryError::Frame(FrameError::Closed))?
    }

    /// Requests the compiled runtime form descriptor for `code_hash` on `CallLane::Control`.
    pub fn state_form(
        &self,
        code_hash: &[u8; wire::CODE_HASH_BYTES],
    ) -> Result<OwnedFd, BoundaryError> {
        let encoded =
            wire::Request::StateForm(wire::StateFormRequest { code_hash: *code_hash }).encode();
        let (bytes, fd) = self.transport.exchange_with_fd(&encoded, CallLane::Control)?;
        let () = self.decode_reply(&bytes)?;
        Ok(fd)
    }

    fn decode_reply<Reply: Decode>(&self, bytes: &[u8]) -> Result<Reply, BoundaryError> {
        match frame::decode_reply(bytes) {
            Ok(reply) => Ok(reply),
            Err(error) => {
                let fatal = BoundaryError::Frame(error);
                self.transport.notify_fatal(&fatal);
                Err(fatal)
            }
        }
    }
}

impl fmt::Debug for BoundaryClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundaryClient").finish_non_exhaustive()
    }
}
