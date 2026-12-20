//! Stateless Unix-socket boundary transport, CPU-derived FIFO lanes, Flight leases, and operator gate.

use core::fmt;
use core::num::NonZero;
use std::collections::VecDeque;
use std::io::Write;
use std::os::fd::{BorrowedFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode as _};
use parking_lot::{Condvar, Mutex};
use shukuzo_core::memory::Charge;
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

pub(crate) mod server;

#[cfg(test)]
mod tests;

const fn u32_to_usize(value: u32) -> usize {
    const { assert!(size_of::<usize>() == size_of::<u64>(), "64-bit target required") };
    let [b0, b1, b2, b3] = value.to_le_bytes();
    usize::from_le_bytes([b0, b1, b2, b3, 0, 0, 0, 0])
}

/// Maximum wire frame size including its 4-byte length/flag prefix.
pub const FRAME_BYTES: usize = frame::FRAME_BYTES;

/// Node and kernel memory allowance for one boundary call, independent of other calls.
pub const CALL_BYTES: usize = frame::CALL_BYTES;

/// Maximum wire request payload size in bytes, derived from `cli::RPC_MAX_REQUEST_MEGABYTES`.
pub const MAX_REQUEST_BYTES: usize = u32_to_usize(crate::cli::RPC_MAX_REQUEST_MEGABYTES) << 20;

/// Stock `--pool-limit` default count (`crates/node/src/pool.rs`), bounding pool batches.
pub const DEFAULT_POOL_COUNT: usize = crate::pool::DEFAULT_POOL_COUNT;

/// Stock `STORAGE_KEYS_PAGED_MAX_COUNT` (`crates/node/src/rpc/keys.rs`).
///
/// Shared as the bound for `StatePage` key pages, `BlockNumbers`/`BlockHashes` batches,
/// `ChainEvents` pages, and the `RemoteBlockchain` header-metadata LRU.
pub const PAGE: usize = u32_to_usize(crate::rpc::keys::PAGE);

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

impl UnsafeGate {
    /// Rejects operations requiring unsafe RPC privileges when the operator ceiling is `Deny`.
    pub const fn check(self, request: &wire::Request) -> Result<(), wire::WireError> {
        if request.requires_unsafe() && matches!(self, Self::Deny) {
            return Err(wire::WireError::UnsafeDenied);
        }
        Ok(())
    }
}

/// Request/reply concurrency lane for non-leased boundary operations (`Operation` and `DescriptorOperation`).
///
/// Leased Flight SQL statements use the dedicated Flight lane exclusively through `BoundaryClient::open_flight`.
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

    /// Derives all three lane widths directly from `workers::pool::Limits` with one worker-bound formula.
    pub fn try_from_limits(limits: &shukuzo_workers::pool::Limits) -> std::io::Result<Self> {
        Ok(Self::from_cpus(limits.cpus, limits.max_workers()?))
    }

    /// Total boundary sockets opened across all three lanes.
    pub const fn total(self) -> usize {
        self.fast.get() + self.control.get() + self.flight
    }
}

/// Unified error returned by boundary client calls and read-only remote surfaces.
#[derive(Debug)]
pub enum BoundaryError {
    /// Framing, transport, admission, or SCALE codec failure.
    Frame(FrameError),
    /// A write operation was attempted against the read-only serving-process view.
    ReadOnly,
    /// The node returned a structured wire error in an `ERROR` frame.
    Remote(wire::WireError),
    /// Operation is unsupported on the read-only remote surface or Flight SQL is disabled.
    Unsupported,
}

impl BoundaryError {
    /// Converts this boundary error into an `sp_blockchain::Error` preserving stock error variants.
    pub fn into_blockchain_error(self) -> sp_blockchain::Error {
        match self {
            Self::Remote(wire::WireError::Blockchain(error)) => error.into_sdk_error(),
            Self::Remote(wire::WireError::StateDiscarded { hash }) => {
                sp_blockchain::Error::UnknownBlock(format!("State already discarded for {hash:?}"))
            }
            Self::Frame(error) => sp_blockchain::Error::Backend(format!("{error}")),
            Self::ReadOnly => sp_blockchain::Error::Backend(String::from("read-only backend")),
            Self::Remote(error) => sp_blockchain::Error::Backend(format!("{error}")),
            Self::Unsupported => {
                sp_blockchain::Error::Backend(String::from("unsupported remote operation"))
            }
        }
    }
}

impl fmt::Display for BoundaryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frame(error) => write!(f, "boundary transport failed: {error}"),
            Self::ReadOnly => f.write_str("write operation rejected on read-only remote view"),
            Self::Remote(error) => write!(f, "{error}"),
            Self::Unsupported => f.write_str("operation is unsupported on remote client"),
        }
    }
}

impl core::error::Error for BoundaryError {
    fn source(&self) -> Option<&(dyn core::error::Error + 'static)> {
        match self {
            Self::Frame(error) => Some(error),
            Self::Remote(error) => Some(error),
            Self::ReadOnly | Self::Unsupported => None,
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

/// Encodes and writes the typed reply (or `WireError`) for one non-descriptor `Operation`.
pub fn reply_op<Op: wire::Operation, S: Write>(
    _op: &Op,
    frames: &mut Frames<S>,
    outcome: Result<&Op::Reply, &wire::WireError>,
) -> Result<(), FrameError> {
    match outcome {
        Ok(reply) => {
            reply.encode_to(frames);
            frames.finish_streamed::<wire::WireError>(Ok(()))
        }
        Err(error) => frames.finish_streamed(Err(error)),
    }
}

/// Encodes and writes the typed reply for one `DescriptorOperation`, always attaching `descriptor` on `Ok`.
pub fn reply_op_with_fd<Op: wire::DescriptorOperation, S: Write + std::os::fd::AsFd>(
    _op: &Op,
    frames: &mut Frames<S>,
    outcome: Result<(&Op::Reply, BorrowedFd<'_>), &wire::WireError>,
) -> Result<(), FrameError> {
    match outcome {
        Ok((reply, descriptor)) => {
            reply.encode_to(frames);
            frames.finish_streamed::<wire::WireError>(Ok(()))?;
            frames.send_descriptor(descriptor)
        }
        Err(error) => frames.finish_streamed(Err(error)),
    }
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

struct CancelToken {
    socket: UnixStream,
    sent: Mutex<bool>,
}

/// Thread-safe one-shot cancel handle for a queued (`PendingFlight`) or active (`FlightLease`) statement.
#[derive(Clone)]
pub struct FlightCancel {
    inner: Arc<CancelToken>,
}

impl FlightCancel {
    /// Signals cancellation at most once by writing `FLIGHT_CANCEL_PREFIX` (`0_u32.to_le_bytes()`).
    ///
    /// Safe to call from any thread or async task while the statement is queued for admission or
    /// running, without blocking on Reply 1 or Reply 2.
    pub fn cancel(&self) {
        let mut sent = self.inner.sent.lock();
        if !*sent {
            *sent = true;
            let mut socket = &self.inner.socket;
            // reason: peer may have already exited or closed the leased socket.
            let _ = socket.write_all(&FLIGHT_CANCEL_PREFIX).ok();
        }
    }

    fn from_socket(socket: UnixStream) -> Self {
        Self { inner: Arc::new(CancelToken { socket, sent: Mutex::new(false) }) }
    }

    /// Prevents any future `cancel()` call on handles cloned for this statement from writing onto
    /// the socket once ownership returns to the lane pool.
    fn disarm(&self) {
        *self.inner.sent.lock() = true;
    }
}

impl fmt::Debug for FlightCancel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightCancel").field("sent", &*self.inner.sent.lock()).finish()
    }
}

/// Active transport-side lease for one admitted Flight statement awaiting Reply 2 (`FlightEnding`).
pub trait FlightLeaseHandle: Send {
    /// Returns a cloneable non-blocking cancel handle for this leased statement.
    fn cancel_handle(&self) -> FlightCancel;

    /// Reads Reply 2 (`FlightEnding`) after the worker stream has closed and returns the socket cleanly.
    fn finish(self: Box<Self>) -> Result<wire::FlightEnding, BoundaryError>;

    /// Writes `FLIGHT_CANCEL_PREFIX` once, reads Reply 2 (`FlightEnding`), and returns the socket cleanly.
    fn cancel(self: Box<Self>) -> Result<wire::FlightEnding, BoundaryError>;
}

/// Admitted Reply 1 head, worker stream descriptor, cancel handle, and live lease for Reply 2.
pub struct OpenedFlight {
    /// Selected finalized head `(number, hash)` decoded from Reply 1.
    pub head: (u32, sp_core::H256),
    /// Inherited SQL worker `UnixStream` file descriptor delivered via `SCM_RIGHTS`.
    pub worker: OwnedFd,
    /// Leased Flight-lane socket handle awaiting Reply 2 (`FlightEnding`) or cancellation.
    pub handle: Box<dyn FlightLeaseHandle>,
}

impl fmt::Debug for OpenedFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenedFlight").field("head", &self.head).finish_non_exhaustive()
    }
}

/// Transport-side pending Flight lease returned immediately after writing `FlightExec` (before Reply 1).
pub trait PendingFlightHandle: Send {
    /// Returns a cloneable non-blocking cancel handle that cancels the statement even before Reply 1.
    fn cancel_handle(&self) -> FlightCancel;

    /// Blocks until Reply 1 arrives, returning the admitted `OpenedFlight` or a structured error.
    fn admitted(self: Box<Self>) -> Result<OpenedFlight, BoundaryError>;
}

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

    /// Checks out a Flight-lane socket, writes `encoded_request`, and returns a cancellable pending lease
    /// immediately before Reply 1 arrives.
    fn open_flight(
        &self,
        encoded_request: &[u8],
    ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError>;

    /// Marks the boundary transport fatally broken (for example after a corrupt reply frame).
    fn notify_fatal(&self, _error: &BoundaryError) {}
}

#[derive(Clone, Copy)]
enum FlightDrain {
    Clean,
    /// `PendingFlight` was dropped after writing `FlightExec` + `FLIGHT_CANCEL_PREFIX`:
    /// drain Reply 1 (and if `Ok`, drain worker FD + Reply 2) before reusing this socket.
    PendingAdmit,
    /// `FlightLease` was dropped after Reply 1 + writing `FLIGHT_CANCEL_PREFIX`:
    /// drain Reply 2 (`FlightEnding`) before reusing this socket.
    PendingEnding,
}

struct WireSlot {
    wire: Wire,
    drain: FlightDrain,
}

const _: () =
    assert!(size_of::<WireSlot>() <= 16, "WireSlot stays compact inside boundary lane pools");

struct Waiter {
    slot: Option<WireSlot>,
    ready: bool,
}

struct LaneSlots {
    idle: VecDeque<WireSlot>,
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
        let idle = sockets
            .into_iter()
            .map(|socket| WireSlot { wire: Wire::new(socket), drain: FlightDrain::Clean })
            .collect();
        Ok(Arc::new(Self {
            slots: Mutex::new(LaneSlots { idle, waiters: VecDeque::new(), closed: false }),
            on_fatal,
        }))
    }

    fn checkout(self: &Arc<Self>) -> Result<Lease, BoundaryError> {
        let ticket = {
            let mut slots = self.slots.lock();
            if slots.closed {
                return Err(BoundaryError::Frame(FrameError::Closed));
            }
            if let Some(slot) = slots.idle.pop_back() {
                assert!(
                    slots.waiters.is_empty(),
                    "idle boundary sockets never coexist with queued waiters"
                );
                return Ok(Lease { lane: Arc::clone(self), slot: Some(slot) });
            }
            let ticket =
                Arc::new((Mutex::new(Waiter { slot: None, ready: false }), Condvar::new()));
            slots.waiters.push_back(Arc::clone(&ticket));
            ticket
        };
        let mut waiter = ticket.0.lock();
        // Bound: woken by FIFO direct handoff in `release` or lane closure in `fail`.
        while !waiter.ready {
            ticket.1.wait(&mut waiter);
        }
        let slot = waiter.slot.take().ok_or(BoundaryError::Frame(FrameError::Closed))?;
        Ok(Lease { lane: Arc::clone(self), slot: Some(slot) })
    }

    /// Hands `slot` directly to the oldest FIFO waiter, preventing barging starvation on 1 core.
    fn release(&self, slot: WireSlot) {
        let mut slots = self.slots.lock();
        if slots.closed {
            return;
        }
        if let Some(oldest) = slots.waiters.pop_front() {
            let mut waiter = oldest.0.lock();
            waiter.slot = Some(slot);
            waiter.ready = true;
            let _ = oldest.1.notify_one();
        } else if matches!(slot.drain, FlightDrain::Clean) {
            slots.idle.push_back(slot);
        } else {
            slots.idle.push_front(slot);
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

/// Checked-out `WireSlot` that returns to its lane ONLY via explicit `release` or `release_with_drain`.
#[clippy::has_significant_drop]
struct Lease {
    lane: Arc<Lane>,
    slot: Option<WireSlot>,
}

impl Lease {
    fn wire(&self) -> &Wire {
        &self.slot.as_ref().expect("boundary lease holds wire until released").wire
    }

    fn wire_mut(&mut self) -> &mut Wire {
        &mut self.slot.as_mut().expect("boundary lease holds wire until released").wire
    }

    fn drain_state(&self) -> FlightDrain {
        self.slot.as_ref().expect("boundary lease holds wire until released").drain
    }

    fn mark_clean(&mut self) {
        self.slot.as_mut().expect("boundary lease holds wire until released").drain =
            FlightDrain::Clean;
    }

    fn release(mut self) {
        if let Some(mut slot) = self.slot.take() {
            slot.drain = FlightDrain::Clean;
            self.lane.release(slot);
        }
    }

    fn release_with_drain(mut self, drain: FlightDrain) {
        if let Some(mut slot) = self.slot.take() {
            slot.drain = drain;
            self.lane.release(slot);
        }
    }

    fn fail(mut self, error: FrameError) -> BoundaryError {
        let _ = self.slot.take();
        self.lane.fail(error)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if self.slot.take().is_some() {
            let _ = self.lane.fail(FrameError::Closed);
        }
    }
}

#[clippy::has_significant_drop]
struct PooledPendingFlight {
    lease: Option<Lease>,
    cancel: FlightCancel,
}

impl PendingFlightHandle for PooledPendingFlight {
    fn cancel_handle(&self) -> FlightCancel {
        self.cancel.clone()
    }

    fn admitted(mut self: Box<Self>) -> Result<OpenedFlight, BoundaryError> {
        let mut lease = self.lease.take().expect("pending flight holds lease until admitted");
        let raw = match lease.wire_mut().read_raw() {
            Ok(raw) => raw,
            Err(error) => {
                self.cancel.disarm();
                return Err(lease.fail(error));
            }
        };
        let bytes = match raw {
            Ok(bytes) => bytes,
            Err(error_bytes) => match frame::decode_error(&error_bytes) {
                Ok(remote) => {
                    self.cancel.disarm();
                    lease.release();
                    return Err(BoundaryError::Remote(remote));
                }
                Err(error) => {
                    self.cancel.disarm();
                    return Err(lease.fail(error));
                }
            },
        };
        let reply: wire::FlightExecReply = match frame::decode_reply(&bytes) {
            Ok(reply) => reply,
            Err(error) => {
                self.cancel.disarm();
                return Err(lease.fail(error));
            }
        };
        let worker = match lease.wire_mut().receive_descriptor() {
            Ok(fd) => fd,
            Err(error) => {
                self.cancel.disarm();
                return Err(lease.fail(error));
            }
        };
        Ok(OpenedFlight {
            head: reply.head,
            worker,
            handle: Box::new(PooledFlightLease { lease: Some(lease), cancel: self.cancel.clone() }),
        })
    }
}

impl Drop for PooledPendingFlight {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.cancel.cancel();
            lease.release_with_drain(FlightDrain::PendingAdmit);
        }
    }
}

#[clippy::has_significant_drop]
struct PooledFlightLease {
    lease: Option<Lease>,
    cancel: FlightCancel,
}

impl PooledFlightLease {
    fn read_ending(
        mut lease: Lease,
        cancel: &FlightCancel,
    ) -> Result<wire::FlightEnding, BoundaryError> {
        let raw = match lease.wire_mut().read_raw() {
            Ok(raw) => raw,
            Err(error) => {
                cancel.disarm();
                return Err(lease.fail(error));
            }
        };
        match raw {
            Ok(bytes) => match frame::decode_reply(&bytes) {
                Ok(ending) => {
                    cancel.disarm();
                    lease.release();
                    Ok(ending)
                }
                Err(error) => {
                    cancel.disarm();
                    Err(lease.fail(error))
                }
            },
            Err(error_bytes) => match frame::decode_error(&error_bytes) {
                Ok(remote) => {
                    cancel.disarm();
                    lease.release();
                    Err(BoundaryError::Remote(remote))
                }
                Err(error) => {
                    cancel.disarm();
                    Err(lease.fail(error))
                }
            },
        }
    }
}

impl FlightLeaseHandle for PooledFlightLease {
    fn cancel_handle(&self) -> FlightCancel {
        self.cancel.clone()
    }

    fn finish(mut self: Box<Self>) -> Result<wire::FlightEnding, BoundaryError> {
        let lease = self.lease.take().expect("flight lease holds wire until finish or cancel");
        Self::read_ending(lease, &self.cancel)
    }

    fn cancel(mut self: Box<Self>) -> Result<wire::FlightEnding, BoundaryError> {
        self.cancel.cancel();
        let lease = self.lease.take().expect("flight lease holds wire until finish or cancel");
        Self::read_ending(lease, &self.cancel)
    }
}

impl Drop for PooledFlightLease {
    fn drop(&mut self) {
        if let Some(lease) = self.lease.take() {
            self.cancel.cancel();
            lease.release_with_drain(FlightDrain::PendingEnding);
        }
    }
}

/// Three-lane FIFO boundary socket pool isolating fast reads, short control calls, and Flight leases.
#[derive(Debug)]
pub struct BoundaryPool {
    fast: Arc<Lane>,
    control: Arc<Lane>,
    flight: Option<Arc<Lane>>,
}

impl BoundaryPool {
    /// Creates a boundary pool from non-empty `fast` and `control` stream sets and optional `flight` streams.
    ///
    /// Pass an empty `flight` vector when SQL serving is disabled (`LaneCounts.flight == 0`).
    /// Any trusted-wire `FrameError` closes the lane and invokes `on_fatal` so the serving process
    /// exits for supervisor respawn instead of running degraded.
    pub fn try_new(
        fast: Vec<UnixStream>,
        control: Vec<UnixStream>,
        flight: Vec<UnixStream>,
        on_fatal: OnFatal,
    ) -> Result<Self, BoundaryError> {
        let flight_lane = if flight.is_empty() {
            None
        } else {
            Some(Lane::try_new(flight, Arc::clone(&on_fatal))?)
        };
        Ok(Self {
            fast: Lane::try_new(fast, Arc::clone(&on_fatal))?,
            control: Lane::try_new(control, on_fatal)?,
            flight: flight_lane,
        })
    }

    /// Closes every idle socket across all lanes without invoking `on_fatal`.
    pub fn close_all(&self) {
        self.fast.close_all();
        self.control.close_all();
        if let Some(flight) = &self.flight {
            flight.close_all();
        }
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

fn drain_flight_lease(lease: &mut Lease) -> Result<(), FrameError> {
    match lease.drain_state() {
        FlightDrain::Clean => Ok(()),
        FlightDrain::PendingAdmit => {
            if lease.wire_mut().read_raw()?.is_ok() {
                let descriptor = lease.wire_mut().receive_descriptor()?;
                drop(descriptor);
                drop(lease.wire_mut().read_raw()?);
            }
            lease.mark_clean();
            Ok(())
        }
        FlightDrain::PendingEnding => {
            drop(lease.wire_mut().read_raw()?);
            lease.mark_clean();
            Ok(())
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
        let (mut lease, bytes) = self.exchange_inner(encoded_request, lane)?;
        let passed = match lease.wire_mut().receive_descriptor() {
            Ok(fd) => fd,
            Err(error) => return Err(lease.fail(error)),
        };
        lease.release();
        Ok((bytes, passed))
    }

    fn open_flight(
        &self,
        encoded_request: &[u8],
    ) -> Result<Box<dyn PendingFlightHandle>, BoundaryError> {
        frame::check_request_len(encoded_request.len(), MAX_REQUEST_BYTES)?;
        let selected = self.flight.as_ref().ok_or(BoundaryError::Unsupported)?;
        let mut lease = selected.checkout()?;
        if let Err(error) = drain_flight_lease(&mut lease) {
            return Err(lease.fail(error));
        }
        if let Err(error) = lease.wire_mut().send_raw(encoded_request, MAX_REQUEST_BYTES) {
            return Err(lease.fail(error));
        }
        let cancel_socket = match lease.wire().socket().try_clone() {
            Ok(socket) => socket,
            Err(io_error) => return Err(lease.fail(FrameError::Io(io_error))),
        };
        let cancel = FlightCancel::from_socket(cancel_socket);
        Ok(Box::new(PooledPendingFlight { lease: Some(lease), cancel }))
    }

    fn notify_fatal(&self, error: &BoundaryError) {
        self.fast.close_all();
        self.control.close_all();
        if let Some(flight) = &self.flight {
            flight.close_all();
        }
        (self.fast.on_fatal)(error);
    }
}

/// Queued Flight SQL statement whose `FlightExec` request has been written to a Flight-lane socket.
///
/// Call `cancel_handle()` to obtain a non-blocking handle that withdraws admission before Reply 1,
/// then call `admitted()` on a blocking thread to receive the worker stream and `FlightLease`.
/// Dropping without calling `admitted()` writes `FLIGHT_CANCEL_PREFIX` without blocking.
#[clippy::has_significant_drop]
pub struct PendingFlight {
    handle: Box<dyn PendingFlightHandle>,
}

impl PendingFlight {
    /// Returns a cloneable non-blocking cancel handle valid before and after Reply 1.
    pub fn cancel_handle(&self) -> FlightCancel {
        self.handle.cancel_handle()
    }

    /// Blocks until the node answers Reply 1, returning the admitted `FlightLease` or an error
    /// (such as `WireError::EmptyPublication` or `WireError::FlightCancelled`).
    pub fn admitted(self) -> Result<FlightLease, BoundaryError> {
        let opened = self.handle.admitted()?;
        Ok(FlightLease {
            head: opened.head,
            worker: Some(UnixStream::from(opened.worker)),
            handle: Some(opened.handle),
        })
    }
}

impl fmt::Debug for PendingFlight {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingFlight").finish_non_exhaustive()
    }
}

/// Active leased Flight SQL statement holding its worker stream and Flight-lane socket until ending.
///
/// Dropping without calling `finish()` or `cancel()` closes the worker stream and writes
/// `FLIGHT_CANCEL_PREFIX` without blocking; the Flight lane drains Reply 2 before reusing the socket.
#[clippy::has_significant_drop]
pub struct FlightLease {
    head: (u32, sp_core::H256),
    worker: Option<UnixStream>,
    handle: Option<Box<dyn FlightLeaseHandle>>,
}

impl FlightLease {
    /// Selected finalized head `(number, hash)` for this statement.
    pub const fn head(&self) -> (u32, sp_core::H256) {
        self.head
    }

    /// Returns a cloneable non-blocking cancel handle for this running statement.
    pub fn cancel_handle(&self) -> FlightCancel {
        self.handle
            .as_ref()
            .expect("flight lease holds handle until finish or cancel")
            .cancel_handle()
    }

    /// Borrows the SQL worker stream attached to this statement.
    pub fn worker(&self) -> &UnixStream {
        self.worker.as_ref().expect("flight lease holds worker stream until finish or cancel")
    }

    /// Mutably borrows the SQL worker stream attached to this statement.
    pub fn worker_mut(&mut self) -> &mut UnixStream {
        self.worker.as_mut().expect("flight lease holds worker stream until finish or cancel")
    }

    /// Closes the worker stream and reads Reply 2 (`FlightEnding`) on the leased Flight socket.
    pub fn finish(mut self) -> Result<wire::FlightEnding, BoundaryError> {
        let _ = self.worker.take();
        let handle = self.handle.take().expect("flight lease holds handle until finish or cancel");
        handle.finish()
    }

    /// Cancels the running worker via `FLIGHT_CANCEL_PREFIX` and reads Reply 2 (`FlightEnding`).
    pub fn cancel(mut self) -> Result<wire::FlightEnding, BoundaryError> {
        let _ = self.worker.take();
        let handle = self.handle.take().expect("flight lease holds handle until finish or cancel");
        handle.cancel()
    }
}

impl Drop for FlightLease {
    fn drop(&mut self) {
        // Drop the worker stream first so the worker observes EOF immediately; dropping the handle
        // then sends `FLIGHT_CANCEL_PREFIX` non-blockingly and schedules Reply 2 drain on reuse.
        let _ = self.worker.take();
        let _ = self.handle.take();
    }
}

impl fmt::Debug for FlightLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FlightLease").field("head", &self.head).finish_non_exhaustive()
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
        let request = op.into_request();
        let secret = request.contains_secret();
        let mut encoded = request.encode();
        drop(request);
        let exchanged = self.transport.exchange(&encoded, Op::LANE);
        if secret {
            encoded.zeroize();
        }
        let bytes = exchanged?;
        self.decode_reply(&bytes)
    }

    /// Executes one non-leased descriptor operation (`StateFormRequest`), always returning an `OwnedFd` on `Ok`.
    pub fn call_with_fd<Op: wire::DescriptorOperation>(
        &self,
        op: Op,
    ) -> Result<(Op::Reply, OwnedFd), BoundaryError> {
        let encoded = op.into_request().encode();
        let (bytes, fd) = self.transport.exchange_with_fd(&encoded, Op::LANE)?;
        let reply = self.decode_reply(&bytes)?;
        Ok((reply, fd))
    }

    /// Writes `FlightExec` onto a Flight-lane socket and immediately returns a cancellable
    /// `PendingFlight` before Reply 1 arrives.
    pub fn open_flight(
        &self,
        op: &wire::FlightExecRequest,
    ) -> Result<PendingFlight, BoundaryError> {
        let encoded = wire::Request::FlightExec(*op).encode();
        let handle = self.transport.open_flight(&encoded)?;
        Ok(PendingFlight { handle })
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
