//! One statement, one socket. The node serves bounded stateless requests without pinning views.

use core::num::NonZeroU32;
use core::ops::{ControlFlow, RangeInclusive};
use core::pin::Pin;
use core::task::{Context, Poll};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use arrow_flight::FlightData;
use bytes::Bytes;
use datafusion::common::DataFusionError;
use parity_scale_codec::{Compact, Decode, Encode};
use parking_lot::Mutex;
use rustix::net::{RecvFlags, SendFlags};
use shukuzo_core::block::{Block, Header};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_core::scale;
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{self, Kind};
use shukuzo_store::file::{self, Row, RowRef};
use shukuzo_store::finality::Finalized;
use shukuzo_store::frame::{self, FrameError, Frames, Pass, ReplyKind, Wire};
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::runtime::RecordedVersion;
use shukuzo_store::{BlockTrie, Clock, HeadRuntime, ReadView, StateBlock, Store, StoreError};
use sp_core::H256;
use sp_runtime::generic::BlockId;
use sp_storage::ChildInfo;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncWrite, Interest, ReadBuf};
use tonic::{Code, Status};

mod remote;
pub mod scan;
mod state;
pub use remote::{Calls, Cursor, Remote};
pub use state::{Forms, Opened, ReadGate};

pub use crate::block::set::BlockSet;

#[cfg(test)]
pub(crate) mod tests;

use scan::{Delivery, Postings, Scan};

/// One frame, including the length and continuation flags.
pub const FRAME_BYTES: usize = frame::FRAME_BYTES;
/// Largest request, including its length.
pub const MAX_REQUEST_BYTES: usize = 4 << 20;
/// Node-side Unix socket buffers, page tables, and one wire frame.
///
/// Serving-child HTTP/2 and tonic transport buffers live in `S` and are charged to `S`'s own
/// grants rather than to SQL worker slots.
const TRANSPORT_BYTES: usize = (2 << 20) + FRAME_BYTES;
/// Store reader cursors, open state, and bounded requests within one call (at least the prior
/// ~29.9 MiB per-call reader share).
const READER_BYTES: usize = 30 << 20;
/// One call's node and kernel allowance: transport + one charged result message + store readers.
pub const CALL_BYTES: usize = TRANSPORT_BYTES + crate::flight::MAX_RESULT_BYTES + READER_BYTES;
/// Maximum SCALE-encoded task frame sent from the serving child to the node.
pub(crate) const MAX_TASK_FRAME_BYTES: usize = crate::flight::MAX_MESSAGE_BYTES + (1 << 10);
/// Maximum SCALE-encoded worker-to-node call frame carrying up to one `MAX_RESULT_BYTES` batch.
const MAX_CALL_FRAME_BYTES: usize = crate::flight::MAX_RESULT_BYTES + (1 << 10);

type Blocks = RangeInclusive<u32>;
type Reads = Vec<import::cursor::FileReads>;
type Names = BTreeMap<String, BTreeSet<String>>;
type Declarations = Vec<(u32, declared::Held)>;
type Records = Vec<(RecordedVersion, Option<Vec<u8>>)>;
type Page = Vec<(Vec<u8>, Vec<u8>)>;

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
mod tags;
pub use tags::{AnswerFrame, Failure, FlightFrame, QueryPayload, Sought, Task, Terminal, Wanted};

/// A reader's handle, local to one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub struct Handle(u32);

impl From<FrameError> for Failure {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Closed => Self::Closed,
            FrameError::Io(error) => {
                Self::Status { code: i32::from(Code::Internal), message: format!("{error}") }
            }
            FrameError::Limit => Self::Limit,
            FrameError::Malformed => Self::Malformed,
            FrameError::Oversized => Self::Oversized,
        }
    }
}

impl From<StoreError> for Failure {
    fn from(error: StoreError) -> Self {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only refusals a reader handles locally need their own tag"
        )]
        match error.reservation() {
            StoreError::MissingParentState { block } => Self::MissingParent(block),
            StoreError::UnknownIndex { block } => Self::UnknownIndex(block),
            StoreError::MissingIndexRows { index, block } => {
                Self::MissingIndexRows { index, block }
            }
            StoreError::KeysPending { block } => Self::KeysPending(block),
            StoreError::MissingHistory { block } => Self::MissingHistory(block),
            StoreError::MissingHead => Self::MissingHead,
            StoreError::InsufficientMemory
            | StoreError::InvalidValue(shukuzo_core::decode::DecodeError::InsufficientMemory {
                requested: _,
            }) => Self::Limit,
            StoreError::QueryClosed => Self::Closed,
            other => Self::from(crate::error::converted(other)),
        }
    }
}

impl From<MemoryError> for Failure {
    fn from(error: MemoryError) -> Self {
        Self::from(StoreError::from(error))
    }
}

impl From<DataFusionError> for Failure {
    fn from(error: DataFusionError) -> Self {
        let status = Status::from(crate::error::wording(&error));
        Self::Status { code: i32::from(status.code()), message: String::from(status.message()) }
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        Self::from(FrameError::from_io(error))
    }
}

impl Failure {
    /// Restores the status or store error for a statement's own operation context.
    pub fn into_error(self) -> DataFusionError {
        match self {
            Self::MissingParent(block) => {
                crate::error::converted(StoreError::MissingParentState { block })
            }
            Self::UnknownIndex(block) => {
                crate::error::converted(StoreError::UnknownIndex { block })
            }
            Self::MissingIndexRows { index, block } => {
                crate::error::converted(StoreError::MissingIndexRows { index, block })
            }
            Self::KeysPending(block) => crate::error::converted(StoreError::KeysPending { block }),
            Self::MissingHistory(block) => {
                crate::error::converted(StoreError::MissingHistory { block })
            }
            Self::MissingHead => crate::error::converted(StoreError::MissingHead),
            Self::Limit => DataFusionError::ResourcesExhausted(format!(
                "node call memory exceeds {CALL_BYTES} bytes"
            )),
            Self::Malformed => crate::error::defect("malformed statement frame"),
            Self::Closed => crate::error::defect("statement socket closed"),
            Self::Oversized => DataFusionError::ResourcesExhausted(format!(
                "statement request exceeds {MAX_REQUEST_BYTES} bytes"
            )),
            Self::InvalidHandle => crate::error::defect("invalid statement handle"),
            Self::Status { code, message } => {
                DataFusionError::External(Box::new(Status::new(Code::from_i32(code), message)))
            }
        }
    }
}

/// Facts shared by the statement's planners and readers, from a single publication.
#[derive(Debug, Decode, Encode)]
pub struct Open {
    /// The requested finalized header.
    pub head: Header,
    /// Execution code hash of the selected head.
    pub code: Option<H256>,
    /// The publication's latest finalized block.
    pub latest: (u32, H256),
    /// The catalogue revision.
    pub revision: u64,
    /// The declaration cache key at the requested header.
    pub declaration_key: (u64, [Option<u32>; 2]),
    /// The oldest authenticated header.
    pub lowest: Option<u32>,
    /// The first block with history.
    pub first: Result<u32, Failure>,
    /// The imported state block.
    pub starting_state: Result<u32, Failure>,
    /// The clock's coverage, including a failure only a timed read requires.
    pub clock: Result<Blocks, Failure>,
    /// Connected write intervals.
    pub writes: Vec<Blocks>,
    /// Genesis and the chain input binding at the selected height.
    pub identity: (H256, H256),
    /// Hash of the chain's hard forks.
    pub hard_forks: H256,
    /// Blocks per immutable file.
    pub blocks_per_file: u32,
    /// The spec's identifier.
    pub id: String,
    /// The spec's name.
    pub name: String,
    /// Address prefix.
    pub ss58_format: Option<u16>,
    /// Token symbol.
    pub token_symbol: Option<String>,
    /// Token decimal places.
    pub token_decimals: Option<u8>,
}

/// Bytes in one Blake2-256 runtime code hash.
pub(crate) const HASH_BYTES: usize = size_of::<H256>();

/// Initialization message sent to a zygote on its declaration socket.
#[derive(Debug, Decode, Encode)]
struct Init<T> {
    ss58_format: Option<u16>,
    open: Option<T>,
}

/// Decoded zygote declaration initialization received from the node.
pub(crate) struct DeclarationInit {
    pub ss58_format: Option<u16>,
    pub client: Option<Client>,
}

impl FlightFrame {
    /// Shares one `FlightData` message's buffers into its wire frame without copying payloads.
    pub fn from_flight_data(data: &FlightData) -> Self {
        Self {
            data_header: data.data_header.clone(),
            data_body: data.data_body.clone(),
            app_metadata: data.app_metadata.clone(),
        }
    }

    /// Converts this wire frame back into a `FlightData` message, rejecting results past
    /// `MAX_RESULT_BYTES`.
    pub fn into_flight_data(self) -> Result<Box<FlightData>, Failure> {
        let data = Box::new(FlightData {
            flight_descriptor: None,
            data_header: self.data_header,
            app_metadata: self.app_metadata,
            data_body: self.data_body,
        });
        if prost::Message::encoded_len(&*data) > crate::flight::MAX_RESULT_BYTES {
            return Err(Failure::Status {
                code: i32::from(Code::ResourceExhausted),
                message: format!(
                    "Flight result message exceeds {} bytes.",
                    crate::flight::MAX_RESULT_BYTES
                ),
            });
        }
        Ok(data)
    }
}

/// Framed statement socket over `shukuzo_store::frame::Wire` for sending a [`Task`] and reading
/// [`AnswerFrame`] replies.
#[derive(Debug)]
pub struct FlightWire(Wire);

impl FlightWire {
    /// Wraps one connected Flight worker socket.
    pub const fn new(socket: UnixStream) -> Self {
        Self(Wire::new(socket))
    }

    /// Acknowledges consumption of one `AnswerFrame::FlightData` frame so the node releases
    /// worker backpressure for the next batch.
    pub fn ack_frame(&self) -> Result<(), Failure> {
        io::Write::write_all(&mut self.0.socket(), &[1_u8]).map_err(Failure::from)
    }

    /// Sends one SCALE-encoded [`Task`] through `Wire::send_raw`.
    pub fn send_task(&mut self, task: &Task) -> Result<(), Failure> {
        send_sized(&mut self.0, &task.encode(), MAX_TASK_FRAME_BYTES)
    }

    /// Reads the next SCALE-encoded [`AnswerFrame`] through `Wire::read_raw`, returning `None` on
    /// clean peer EOF.
    pub fn next_answer(&mut self) -> Result<Option<AnswerFrame>, Failure> {
        match self.0.read_raw() {
            Ok(Ok(bytes)) => Ok(Some(frame::decode_reply(&bytes)?)),
            Ok(Err(error_bytes)) => Err(frame::decode_error::<Failure>(&error_bytes)?),
            Err(FrameError::Closed) => Ok(None),
            Err(error) => Err(Failure::from(error)),
        }
    }
}

fn read_answer<T: Decode>(wire: &mut Wire) -> Result<T, Failure> {
    let mut reply = Vec::new();
    read_payload(wire, &mut reply)?;
    Ok(frame::decode_reply(&reply)?)
}

fn read_payload(wire: &mut Wire, reply: &mut Vec<u8>) -> Result<(), Failure> {
    match wire.read_into(reply, &mut |_| Ok::<_, FrameError>(()))? {
        ReplyKind::Reply => Ok(()),
        ReplyKind::Error => Err(frame::decode_error::<Failure>(reply)?),
    }
}

fn send_sized(wire: &mut Wire, encoded: &[u8], max_bytes: usize) -> Result<(), Failure> {
    if frame::check_request_len(encoded.len(), max_bytes).is_err() {
        // reason: the peer socket may already be closed; returning Oversized ends the call either way.
        wire.socket().shutdown(std::net::Shutdown::Both).unwrap_or(());
        return Err(Failure::Oversized);
    }
    wire.send_raw(encoded, max_bytes)?;
    Ok(())
}

fn call_wire<T: Decode, R: Encode>(wire: &mut Wire, request: &R) -> Result<T, Failure> {
    let mut reply = Vec::new();
    exchange(wire, &request.encode(), &mut reply)?;
    Ok(frame::decode_reply(&reply)?)
}

fn exchange(wire: &mut Wire, request: &[u8], reply: &mut Vec<u8>) -> Result<(), Failure> {
    send_sized(wire, request, MAX_REQUEST_BYTES)?;
    crate::probe::count(crate::probe::Site::Request { socket: wire.socket() }, 1);
    read_payload(wire, reply)
}

fn borrowed_rows(mut reply: &[u8]) -> Result<(Vec<Option<RowRef<'_>>>, Reads), StoreError> {
    let count = Compact::<u32>::decode(&mut reply)?.0;
    let mut rows = Vec::new();
    for _ in 0..count {
        // reason: the request asked for the whole answer.
        let Ok(found) = Result::<bool, import::Unread>::decode(&mut reply)? else {
            return Err(StoreError::RecordMismatch);
        };
        rows.push(if found { Some(RowRef::read(&mut reply)?) } else { None });
    }
    Ok((rows, scale::decode_all(reply)?))
}

fn open_state(wire: &mut Wire, request: StateOpen) -> Result<Opened, Failure> {
    let have = request.have;
    let mut opened: Opened = call_wire(wire, &WorkerFrame::Request(Request::StateOpen(request)))?;
    if have == Some(opened.hash) {
        return Ok(opened);
    }
    opened.form = Some(std::fs::File::from(wire.receive_descriptor()?));
    Ok(opened)
}

fn open_state_client(client: &Client, request: StateOpen) -> Result<Opened, Failure> {
    open_state(&mut client.wire.lock(), request)
}

fn select_client(
    client: &Client,
    request: Selection,
) -> Result<(Blocks, declared::Runtime), Failure> {
    let mut selected = client.selected.lock();
    match &*selected {
        Some(answer) if answer.0.contains(&request.block) => Ok(answer.clone()),
        Some(_) | None => {
            let answer = call_client(client, Request::Selection(request))?;
            Ok(selected.insert(answer).clone())
        }
    }
}

fn call_client<T: Decode>(client: &Client, request: Request) -> Result<T, Failure> {
    let mut wire = client.wire.lock();
    call_wire(&mut wire, &WorkerFrame::Request(request))
}

fn send_reply<S, T: Encode>(
    frames: &mut Frames<S>,
    result: &Result<T, Failure>,
) -> Result<(), Failure> {
    match result {
        Ok(value) => {
            frames.reply::<T, Failure>(Ok(value))?;
            Ok(())
        }
        Err(Failure::Closed) => Err(Failure::Closed),
        Err(Failure::InvalidHandle) => Err(Failure::InvalidHandle),
        Err(error) => {
            frames.reply::<T, Failure>(Err(error))?;
            if matches!(error, Failure::Limit) {
                return Err(Failure::Limit);
            }
            Ok(())
        }
    }
}

fn send_open_reply<S>(
    frames: &mut Frames<S>,
    result: &Result<Opened, Failure>,
) -> Result<(), Failure> {
    match result {
        Ok(opened) => {
            frames.reply_with_fd::<Opened, Failure>(
                Ok(opened),
                opened.form.as_ref().map(|file| file.as_fd()),
            )?;
            Ok(())
        }
        Err(_) => send_reply(frames, result),
    }
}

/// The worker's end of one statement.
#[derive(Debug)]
pub struct Client {
    format: Option<shukuzo_core::ss58::Format>,
    open: Open,
    wire: Mutex<Wire>,
    /// The last answered selection, which holds for each block of its span.
    selected: Mutex<Option<(Blocks, declared::Runtime)>>,
}

impl Client {
    /// Reads the zygote declaration initialization.
    pub(crate) fn connect_declaration(socket: UnixStream) -> Result<DeclarationInit, Failure> {
        let mut wire = Wire::new(socket);
        let init: Init<Open> = read_answer(&mut wire)?;
        let client = init.open.map(|open| Self::new(open, wire));
        Ok(DeclarationInit { ss58_format: init.ss58_format, client })
    }

    /// Reads the statement assignment for one forked worker call.
    pub(crate) fn connect_work(socket: UnixStream) -> Result<(Self, Task), Failure> {
        let mut wire = Wire::new(socket);
        let (open, task) = read_answer(&mut wire)?;
        Ok((Self::new(open, wire), task))
    }

    /// The immutable facts received at the start of the call.
    pub const fn open(&self) -> &Open {
        &self.open
    }

    pub(crate) const fn format(&self) -> Option<shukuzo_core::ss58::Format> {
        self.format
    }

    /// Sends one encoded `FlightData` message to the node and awaits backpressure credit.
    pub(crate) fn send_flight_data(&self, data: &FlightData) -> Result<(), Failure> {
        let mut wire = self.wire.lock();
        let frame =
            WorkerFrame::Answer(AnswerFrame::FlightData(FlightFrame::from_flight_data(data)));
        send_sized(&mut wire, &frame.encode(), MAX_CALL_FRAME_BYTES)?;
        read_answer(&mut wire)
    }

    /// Sends the final answer frame of a statement call to the node.
    pub(crate) fn send_terminal(&self, terminal: Terminal) -> Result<(), Failure> {
        let mut wire = self.wire.lock();
        let frame = WorkerFrame::Answer(AnswerFrame::End(terminal));
        send_sized(&mut wire, &frame.encode(), MAX_CALL_FRAME_BYTES)
    }

    /// The block of each of `instants`, over as many requests as they take.
    pub(crate) fn blocks_at(&self, instants: Vec<(i128, String)>) -> Result<Vec<u32>, Failure> {
        let mut blocks = Vec::new();
        let mut left = instants.into_iter();
        // Bound: each request takes at least one instant.
        while !left.as_slice().is_empty() {
            let count = fitting(left.as_slice());
            blocks.extend(self.resolve(left.by_ref().take(count).collect())?);
        }
        Ok(blocks)
    }

    /// The row at each of `pairs`, over as many requests as the keys and the rows take.
    pub(crate) fn rows_at(
        &self,
        entry: &Entry,
        pairs: &[(Option<Bytes>, u32)],
        provenance: Provenance,
    ) -> Result<(Vec<Option<Row>>, Reads), Failure> {
        let mut rows = Vec::new();
        rows.resize_with(pairs.len(), || None);
        let mut reads = Reads::new();
        // reason: `rows` was just given one row for each pair.
        let mut left: Vec<_> = pairs.iter().zip(&mut rows).collect();
        // Bound: each request reads at least one pair.
        while !left.is_empty() {
            let count = fitting(left.iter().map(|(pair, _)| *pair));
            let mut rest = left.into_iter();
            let sent: Vec<_> = rest.by_ref().take(count).collect();
            let asked = sent.iter().map(|(pair, _)| (*pair).clone()).collect();
            let (answers, files) = self.point_pairs(entry.clone(), asked, false, provenance)?;
            reads.extend(files);
            left = Vec::new();
            // reason: the node answers every pair sent.
            for ((pair, row), answer) in sent.into_iter().zip(answers) {
                match answer {
                    Ok(found) => *row = found,
                    Err(import::Unread) => left.push((pair, row)),
                }
            }
            left.extend(rest);
        }
        Ok((rows, reads))
    }

    /// The row at each of `pairs`, all of one reply that the rows borrow.
    pub(crate) fn borrow_pairs<'reply>(
        &self,
        entry: &Entry,
        pairs: Vec<(Option<Bytes>, u32)>,
        provenance: Provenance,
        reply: &'reply mut Vec<u8>,
    ) -> Result<(Vec<Option<RowRef<'reply>>>, Reads), Failure> {
        let request = Pairs { entry: entry.clone(), pairs, whole: true, provenance };
        let request = WorkerFrame::Request(Request::Pairs(request)).encode();
        exchange(&mut self.wire.lock(), &request, reply)?;
        borrowed_rows(reply).map_err(|_error| Failure::Malformed)
    }

    fn new(open: Open, wire: Wire) -> Self {
        Self {
            format: crate::ss58::format(open.ss58_format),
            open,
            wire: Mutex::new(wire),
            selected: Mutex::new(None),
        }
    }
}

/// How many of `items`, from the first, go in one request; one that is too large goes alone.
fn fitting<'item, T: Encode + 'item, Items: IntoIterator<Item = &'item T>>(items: Items) -> usize {
    let (mut count, mut bytes) = (0, 0);
    for item in items {
        bytes += item.encoded_size();
        if count > 0 && bytes > MAX_REQUEST_BYTES / 2 {
            break;
        }
        count += 1;
    }
    count
}

struct DefinitionsCursor {
    kind: Kind,
    through: u32,
    after: Option<(String, String, u32)>,
    done: bool,
    retained: Charge,
}

enum Capture {
    History(Vec<Requested>),
    Definitions(Box<DefinitionsCursor>),
    Scan(Box<Scan>),
    Postings(Box<Postings>),
}

struct Node {
    pass: Arc<Pass>,
    clock: Result<Clock, Failure>,
    store: Arc<Store>,
    head: Finalized,
    latest: (u32, H256),
    forms: Arc<Forms>,
    reads: ReadGate,
    state: Option<(Handle, StateBlock)>,
    budget: Arc<Budget>,
    next: u32,
    captures: BTreeMap<Handle, (Capture, Charge)>,
}

/// The node computes a head's facts once and drops its [`ReadView`] before serving requests.
#[derive(Clone)]
pub struct Publication {
    store: Arc<Store>,
    head: Finalized,
    clock: Result<Arc<Clock>, Failure>,
    open: Arc<Open>,
    reads: ReadGate,
}

impl core::fmt::Debug for Publication {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Publication").field("open", &self.open).finish_non_exhaustive()
    }
}

impl Publication {
    /// Captures one finalized head's opening facts and drops `view` so no store publication is pinned.
    pub fn capture(
        view: ReadView,
        requested: Option<&BlockId<Block>>,
        reads: ReadGate,
    ) -> Result<Option<Self>, Failure> {
        let Some(at) = view.finalized(requested)? else { return Ok(None) };
        let store = Arc::clone(view.store());
        let chain = store.chain();
        let head = at.header();
        let latest = view.head().ok_or(StoreError::MissingHead)?;
        let clock = view.clock().map_err(Failure::from);
        let HeadRuntime { code, declaration_key } = view.head_runtime(&at)?;
        let open = Open {
            head: head.clone(),
            code,
            latest,
            revision: view.revision(),
            declaration_key,
            lowest: view.lowest_number(),
            first: view.first_history_point().map_err(Failure::from),
            starting_state: view.starting_state().map_err(Failure::from),
            clock: clock.as_ref().map(|clock| clock.blocks()).map_err(Clone::clone),
            writes: view.write_ranges(&at),
            identity: chain.identity(head.number),
            hard_forks: chain.hard_forks(),
            blocks_per_file: chain.blocks_per_file(),
            id: String::from(chain.id()),
            name: String::from(chain.name()),
            ss58_format: chain.ss58_format().map(u16::from),
            token_symbol: chain.token_symbol().map(String::from),
            token_decimals: chain.token_decimals(),
        };
        drop(view);
        Ok(Some(Self { store, head: at, clock, open: Arc::new(open), reads }))
    }

    /// Number and hash of the selected finalized head block.
    pub fn head(&self) -> (u32, H256) {
        (self.head.header().number, self.head.hash())
    }
}

/// The publications statements start from. The one at the store's head is kept until the store
/// commits again.
pub struct Publications {
    store: Arc<Store>,
    reads: ReadGate,
    kept: Mutex<Option<(u64, Publication)>>,
}

impl core::fmt::Debug for Publications {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Publications").finish_non_exhaustive()
    }
}

impl Publications {
    /// The publications of `store`, whose statements read through `reads`.
    pub const fn new(store: Arc<Store>, reads: ReadGate) -> Self {
        Self { store, reads, kept: Mutex::new(None) }
    }

    /// The publication at `requested` if it is the one kept. Reads nothing.
    pub fn kept(&self, requested: Option<&BlockId<Block>>) -> Option<Publication> {
        let kept = self.kept.lock();
        let (commit, publication) = kept.as_ref()?;
        let (number, hash) = publication.head();
        let head = match requested {
            None => true,
            Some(BlockId::Number(requested)) => *requested == number,
            Some(BlockId::Hash(requested)) => *requested == hash,
        };
        if head && *commit == self.store.latest_commit() { Some(publication.clone()) } else { None }
    }

    /// Captures the publication at `requested`, and keeps it if it is the head and whole.
    pub fn capture(
        &self,
        requested: Option<&BlockId<Block>>,
    ) -> Result<Option<Publication>, Failure> {
        let view = self.store.read_view();
        let commit = view.commit();
        let captured = Publication::capture(view, requested, self.reads.clone())?;
        if let Some(publication) = &captured {
            let open = &publication.open;
            // reason: a read that failed can succeed for the next statement.
            let whole = open.clock.is_ok() && open.first.is_ok() && open.starting_state.is_ok();
            if whole && open.latest == publication.head() {
                let mut kept = self.kept.lock();
                // A capture that a commit overtook comes after the one that saw it.
                if kept.as_ref().is_none_or(|(newest, _)| commit > *newest) {
                    *kept = Some((commit, publication.clone()));
                }
            }
        }
        Ok(captured)
    }
}

fn wait_worker_form(
    store: &Store,
    hash: &[u8; HASH_BYTES],
    peer: &UnixStream,
) -> Result<std::fs::File, Failure> {
    let pending = store.worker_form(hash).map_err(crate::error::external("runtime form"))?;
    pending
        .wait(Some(peer))
        .map(std::fs::File::from)
        .map_err(|error| Failure::from(crate::error::external("runtime form")(error)))
}

/// Builds the node-side compiled-form provider bound to `store` and cancellation peer `socket`.
fn forms_for<S: Send + Sync + 'static>(
    store: &Arc<Store>,
    socket: &Arc<S>,
    stream: fn(&S) -> &UnixStream,
) -> Arc<Forms> {
    let weak = Arc::downgrade(store);
    let peer = Arc::clone(socket);
    Arc::new(move |code, charge| {
        import::check(charge)?;
        let Some(live) = weak.upgrade() else { return Err(Failure::Closed) };
        wait_worker_form(&live, &code.hash(), stream(&peer))
    })
}

/// Async adapter over a duplicated blocking `UnixStream` using `MSG_DONTWAIT` so `O_NONBLOCK`
/// never leaks onto the shared open file description.
struct DontWaitSocket(AsyncFd<UnixStream>);

impl DontWaitSocket {
    fn try_new(socket: &UnixStream) -> io::Result<Self> {
        let dup = socket.try_clone()?;
        // SAFETY: `dup` is owned by `AsyncFd` and remains open and unchanged until drop.
        let registered = unsafe {
            AsyncFd::register_with_interest(dup, Interest::READABLE | Interest::WRITABLE)
        }?;
        Ok(Self(registered))
    }

    async fn closed(&self) {
        // Bound: waits until the worker closes its end of the Unix socket.
        loop {
            let Ok(mut guard) = self.0.readable().await else { return };
            if guard.ready().is_read_closed() {
                return;
            }
            let mut probe = [0_u8; 1];
            match rustix::net::recv(
                self.0.get_ref(),
                &mut probe,
                RecvFlags::PEEK | RecvFlags::DONTWAIT,
            ) {
                Ok((0, _)) => return,
                Ok(_) => {
                    // Unread worker bytes can only appear if the worker violated the send/ack
                    // protocol; parking avoids a busy-spin, and preemption still releases the full
                    // slot immediately in `Parent::report` via `release_all`.
                    core::future::pending::<()>().await;
                }
                Err(rustix::io::Errno::AGAIN | rustix::io::Errno::INTR) => {
                    guard.clear_ready();
                }
                Err(_) => return,
            }
        }
    }
}

impl AsyncRead for DontWaitSocket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        // Bound: retries only on EINTR or spurious readiness.
        loop {
            let mut guard = core::task::ready!(self.0.poll_read_ready(cx))?;
            match guard.try_io(|inner| {
                let (read, _) = rustix::net::recv(
                    inner.get_ref(),
                    buf.initialize_unfilled(),
                    RecvFlags::DONTWAIT,
                )
                .map_err(|errno| io::Error::from_raw_os_error(errno.raw_os_error()))?;
                Ok(read)
            }) {
                Ok(Ok(read)) => {
                    buf.advance(read);
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_would_block) => {}
            }
        }
    }
}

impl AsyncWrite for DontWaitSocket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        // Bound: retries only on EINTR or spurious readiness.
        loop {
            let mut guard = core::task::ready!(self.0.poll_write_ready(cx))?;
            match guard.try_io(|inner| {
                rustix::net::send(inner.get_ref(), buf, SendFlags::DONTWAIT)
                    .map_err(|errno| io::Error::from_raw_os_error(errno.raw_os_error()))
            }) {
                Ok(Ok(written)) => return Poll::Ready(Ok(written)),
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => {}
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_would_block) => {}
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.0.get_ref().shutdown(std::net::Shutdown::Write))
    }
}

async fn write_reply_async<W: AsyncWrite + Unpin, T: Encode>(
    stream: &mut W,
    result: &Result<T, Failure>,
) -> Result<(), Failure> {
    match result {
        Ok(value) => {
            frame::write_framed_async(stream, &value.encode(), ReplyKind::Reply).await?;
            Ok(())
        }
        Err(Failure::Closed) => Err(Failure::Closed),
        Err(Failure::InvalidHandle) => Err(Failure::InvalidHandle),
        Err(error) => {
            frame::write_framed_async(stream, &error.encode(), ReplyKind::Error).await?;
            if matches!(error, Failure::Limit) {
                return Err(Failure::Limit);
            }
            Ok(())
        }
    }
}

async fn send_answer_failure_async(stream: &mut tokio::net::UnixStream, error: &Failure) {
    // reason: best-effort failure frame; the serving child may have already disconnected.
    write_reply_async::<_, &AnswerFrame>(stream, &Err(error.clone())).await.unwrap_or(());
}

fn prepare_declaration(
    socket: Arc<UnixStream>,
    store: &Arc<Store>,
    reads: ReadGate,
) -> Result<Option<(Node, Frames<UnixStream>)>, Failure> {
    let ss58_format = store.chain().ss58_format().map(u16::from);
    let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
    let forms = forms_for(store, &socket, |sock| sock);
    let publication = match Publication::capture(store.read_view(), None, reads) {
        Ok(publication) => publication,
        Err(error) => {
            drop(send_reply(&mut frames, &Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    let Some(publication) = publication else {
        send_reply(&mut frames, &Ok(Init::<Open> { ss58_format, open: None }))?;
        return Ok(None);
    };
    let budget = frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(&socket));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let node = match Node::try_new(publication, forms, budget, pass) {
        Ok(node) => node,
        Err(error) => {
            drop(send_reply(&mut frames, &Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    send_reply(&mut frames, &Ok(Init { ss58_format, open: Some(open.as_ref()) }))?;
    Ok(Some((node, frames)))
}

/// Serves one zygote's declaration load asynchronously until it finishes and closes `socket`.
pub async fn serve_declaration(
    socket: UnixStream,
    store: &Arc<Store>,
    reads: ReadGate,
    blocking: tokio::runtime::Handle,
) -> Result<(), Failure> {
    let mut worker_async = DontWaitSocket::try_new(&socket)?;
    let socket = Arc::new(socket);
    let store = Arc::clone(store);
    let Some((node, frames)) = blocking
        .spawn_blocking(move || prepare_declaration(socket, &store, reads))
        .await
        .map_err(|error| Failure::from(crate::error::external("declaration")(error)))??
    else {
        return Ok(());
    };
    serve_loop(node, frames, &mut worker_async, None, &blocking).await
}

/// Serves one leased Flight worker call asynchronously between the serving child's `client`
/// socket and the SQL worker's `worker` socket.
///
/// Reads one [`Task`] from `client`, sends `Work` to `worker`, answers every worker store request
/// from `publication` inside `CALL_BYTES` on `blocking`, and forwards every [`AnswerFrame`]
/// straight to `client` before acknowledging each `FlightData` frame to the worker so backpressure
/// flows end to end without pinning a blocking thread while idle.
pub async fn serve_flight_call<S: Send + Sync + 'static>(
    worker: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    client: UnixStream,
    publication: Publication,
    blocking: tokio::runtime::Handle,
) -> Result<(), Failure> {
    client.set_nonblocking(true)?;
    let mut client_async = tokio::net::UnixStream::from_std(client)?;
    let mut worker_async = DontWaitSocket::try_new(stream(&worker))?;

    let forms = forms_for(&publication.store, &worker, stream);
    let worker_frames = Frames::new(Arc::clone(&worker), stream);
    let budget = worker_frames
        .budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(stream(&worker)));
    let open = Arc::clone(&publication.open);
    let pass = worker_frames.pass();
    let node = match Node::try_new(publication, forms, budget, pass) {
        Ok(node) => node,
        Err(error) => {
            send_answer_failure_async(&mut client_async, &error).await;
            return Ok(());
        }
    };
    let mut task_charge = match node.budget.charge(0) {
        Ok(charge) => charge,
        Err(error) => {
            send_answer_failure_async(&mut client_async, &Failure::from(error)).await;
            return Ok(());
        }
    };
    let task = tokio::select! {
        biased;
        () = worker_async.closed() => return Ok(()),
        outcome = frame::read_request_async::<_, Task>(
            &mut client_async,
            MAX_TASK_FRAME_BYTES,
            &mut task_charge,
        ) => match outcome {
            Ok(Some(task)) => task,
            Ok(None) | Err(FrameError::Closed) => return Ok(()),
            Err(error) => {
                let failure = Failure::from(error);
                tokio::select! {
                    biased;
                    () = worker_async.closed() => {}
                    () = send_answer_failure_async(&mut client_async, &failure) => {}
                }
                return Ok(());
            }
        },
    };
    write_reply_async(&mut worker_async, &Ok((open.as_ref(), &task))).await?;
    drop(task);
    drop(task_charge);

    if let Err(error) =
        serve_loop(node, worker_frames, &mut worker_async, Some(&mut client_async), &blocking).await
        && !matches!(error, Failure::Closed)
    {
        tokio::select! {
            biased;
            () = worker_async.closed() => {}
            () = send_answer_failure_async(&mut client_async, &error) => {}
        }
    }
    Ok(())
}

/// SCALE variant discriminants for raw zero-copy forwarding of `WorkerFrame::Answer`.
const WORKER_FRAME_ANSWER: u8 = 1;
const ANSWER_FRAME_FLIGHT_DATA: u8 = 0;
const ANSWER_FRAME_END: u8 = 1;

async fn forward_answer(
    bytes: Vec<u8>,
    frame_charge: Charge,
    charge: Charge,
    worker_async: &mut DontWaitSocket,
    client: &mut tokio::net::UnixStream,
) -> Result<ControlFlow<()>, Failure> {
    let answer = bytes.get(1..).ok_or(Failure::Malformed)?;
    let is_end = match answer.first() {
        Some(&ANSWER_FRAME_FLIGHT_DATA) => false,
        Some(&ANSWER_FRAME_END) => true,
        _ => return Err(Failure::Malformed),
    };
    tokio::select! {
        biased;
        () = worker_async.closed(), if !is_end => return Err(Failure::Closed),
        sent = frame::write_framed_async(client, answer, ReplyKind::Reply) => sent?,
    }
    drop((bytes, frame_charge, charge));
    if is_end {
        return Ok(ControlFlow::Break(()));
    }
    tokio::select! {
        biased;
        () = worker_async.closed() => return Err(Failure::Closed),
        acked = frame::read_ack_async(client) => acked?,
    }
    write_reply_async(worker_async, &Ok(())).await?;
    Ok(ControlFlow::Continue(()))
}

async fn serve_loop<S: Send + Sync + 'static>(
    mut node: Node,
    mut worker_frames: Frames<S>,
    worker_async: &mut DontWaitSocket,
    mut client_async: Option<&mut tokio::net::UnixStream>,
    blocking: &tokio::runtime::Handle,
) -> Result<(), Failure> {
    let (limit, task_name) = if client_async.is_some() {
        (MAX_CALL_FRAME_BYTES, "flight read")
    } else {
        (MAX_REQUEST_BYTES, "declaration read")
    };
    // Bound: each pass reads one worker frame until EOF, cancellation, error, or terminal answer.
    loop {
        let mut charge = node.budget.charge(0)?;
        let (bytes, frame_charge) =
            match frame::read_raw_request_async(worker_async, limit, &mut charge).await {
                Ok(Some(frame)) => frame,
                Ok(None) => return Ok(()),
                Err(FrameError::Limit) => {
                    // The client still needs the refusal if the worker has already closed.
                    drop(write_reply_async::<_, ()>(worker_async, &Err(Failure::Limit)).await);
                    return Err(Failure::Limit);
                }
                Err(error) => return Err(Failure::from(error)),
            };
        if bytes.first() == Some(&WORKER_FRAME_ANSWER) {
            let Some(client) = client_async.as_deref_mut() else { return Err(Failure::Malformed) };
            match forward_answer(bytes, frame_charge, charge, worker_async, client).await? {
                ControlFlow::Break(()) => return Ok(()),
                ControlFlow::Continue(()) => continue,
            }
        }
        let decoded = match frame::decode_charged_request::<WorkerFrame>(&bytes, &mut charge) {
            Ok(frame) => frame,
            Err(FrameError::Limit) => {
                drop(write_reply_async::<_, ()>(worker_async, &Err(Failure::Limit)).await);
                return Err(Failure::Limit);
            }
            Err(error) => return Err(Failure::from(error)),
        };
        let WorkerFrame::Request(request) = decoded else { return Err(Failure::Malformed) };
        drop(bytes);
        drop(frame_charge);
        let (next_node, next_frames, outcome) = blocking
            .spawn_blocking(move || {
                let outcome = request.dispatch(&mut node, &mut worker_frames, &mut charge);
                (node, worker_frames, outcome)
            })
            .await
            .map_err(|error| Failure::from(crate::error::external(task_name)(error)))?;
        node = next_node;
        worker_frames = next_frames;
        outcome?;
    }
}

/// A name's declaration for a contiguous run of states.
#[derive(Debug, Decode, Encode)]
pub struct NameRun {
    /// Pallet containing the declaration.
    pub pallet: String,
    /// Member name.
    pub member: String,
    /// States in which the declaration holds.
    pub states: Blocks,
    /// The declared value or the reason it could not be read.
    pub value: Result<declared::Definition, declared::Unread>,
}

/// A value whose outer declarations a reader needs.
#[derive(Debug, Decode, Encode)]
pub struct LayoutRequest {
    /// References in the local type trees.
    pub needed: declared::References,
    /// States the reader will visit.
    pub states: Blocks,
    /// Whether the reader always needs the value.
    pub usage: declared::ValueUse,
}

/// A prepared index and its coverage.
#[derive(Debug, Decode, Encode)]
pub struct Lookup {
    /// Identifies the index until release.
    pub id: Handle,
    /// The covered blocks.
    pub blocks: Blocks,
    /// Why coverage ended.
    pub refusal: Option<Failure>,
}

pub(crate) trait Reply {
    type Value: Encode;
}
type Answer<T> = Result<<T as Reply>::Value, Failure>;

/// Each row declares a request, its client method and reply.
macro_rules! requests {
    (@method $variant:ident $name:ident ($($arg:ident: $ty:ty),*) -> $reply:ty) => {
        #[doc = concat!("Reads `", stringify!($name), "` from this statement's publication.")]
        pub fn $name(&self, $($arg: $ty),*) -> Result<$reply, Failure> {
            let args = $variant { $($arg),* };
            requests!(@call $variant self, args)
        }
    };
    (@call StateOpen $client:ident, $args:ident) => { open_state_client($client, $args) };
    (@call Selection $client:ident, $args:ident) => { select_client($client, $args) };
    (@call $other:ident $client:ident, $args:ident) => { call_client($client, Request::$other($args)) };
    (@reply StateOpen $frames:ident, $reply:ident) => { send_open_reply($frames, &$reply) };
    (@reply $other:ident $frames:ident, $reply:ident) => { send_reply($frames, &$reply) };
    ($($variant:ident $([$($derive:ident),*])? $name:ident ($($arg:ident: $ty:ty),*) -> $reply:ty;)*) => {
        $(#[derive($($($derive,)*)? Decode, Encode)] pub(crate) struct $variant { $($arg: $ty),* }
        impl Reply for $variant { type Value = $reply; })*
        #[expect(
            clippy::as_conversions,
            clippy::cast_possible_truncation,
            clippy::disallowed_methods,
            trivial_numeric_casts,
            reason = "the SCALE derive casts variant indices to bytes and converts their tags"
        )]
        mod requests {
            use parity_scale_codec::{Decode, Encode};

            #[derive(Decode, Encode)]
            pub(crate) enum Request { $($variant(crate::boundary::$variant)),* }

            #[derive(Decode, Encode)]
            pub(crate) enum WorkerFrame {
                Request(Request),
                Answer(crate::boundary::AnswerFrame),
            }
        }
        use requests::{Request, WorkerFrame};
        impl Client {
            $(requests!(@method $variant $name ($($arg: $ty),*) -> $reply);)*
        }
        impl Request {
            fn dispatch<S: Send + Sync + 'static>(
                self,
                node: &mut Node,
                frames: &mut Frames<S>,
                charge: &mut Charge,
            ) -> Result<(), Failure> {
                match self { $(Self::$variant(args) => {
                    frames.begin(&node.reads);
                    let reply = node.$name(args, charge);
                    requests!(@reply $variant frames, reply)
                }),* }
            }
        }
    };
}

requests! {
    Numbers numbers(hashes: Vec<H256>) -> Vec<Option<u32>>;
    RequireState require_state_range(blocks: Blocks) -> ();
    RequireTime require_time(blocks: Blocks) -> ();
    Shorter shorter_durations(blocks: Blocks) -> Option<bool>;
    Gather gather(runs: Vec<(u32, u32)>) -> Vec<i64>;
    Resolve resolve(instants: Vec<(i128, String)>) -> Vec<u32>;
    First first_time(blocks: Blocks, at_least_ms: i128) -> u32;
    DeclaredNames declared_names(kind: Kind, states: Blocks) -> Names;
    Declared declarations(kind: Kind, pallet: String, member: String, through: u32) -> Declarations;
    Runs declaration_runs(kind: Kind, pallet: String, member: String, blocks: Blocks) -> Declarations;
    Timeline timeline(kind: Kind, pallet: String, member: String, blocks: Blocks) -> Vec<declared::Row>;
    Runtimes runtime_runs(blocks: Blocks) -> Vec<declared::Run>;
    PostState [Clone, Copy] post_state_runtime(block: u32) -> Option<declared::Run>;
    Selection [Clone, Copy] selection(block: u32) -> (Blocks, declared::Runtime);
    Storage storage_at(name: declared::StorageName, block: u32) -> declared::Resolved;
    Outers [Clone, Copy] outers_at(state: u32, needed: declared::References) -> (Blocks, [Option<Stored>; 2]);
    Errors [Clone, Copy] errors_at(state: u32) -> declared::ErrorsAt;
    StartDefinitions [Clone, Copy] definitions(kind: Kind, through: u32) -> Handle;
    NextDefinitions [Clone, Copy] next_definitions(id: Handle, limit: NonZeroU32) -> Vec<NameRun>;
    Layouts layouts(id: Handle, values: Vec<LayoutRequest>) -> Vec<Option<(u32, [Option<Stored>; 2])>>;
    Executed executed_codes(states: Blocks, blocks: Blocks) -> Vec<declared::Execution>;
    RecordBatch records(hashes: Vec<[u8; HASH_BYTES]>, metadata: bool) -> Records;
    Pairs point_pairs(entry: Entry, pairs: Vec<(Option<Bytes>, u32)>, whole: bool, provenance: Provenance) -> (Vec<import::Answer>, Reads);
    AsOf as_of_rows(entry: Entry, block: u32, prefixes: Vec<Vec<u8>>, after: Option<Vec<u8>>, columns: import::Columns, rows: NonZeroU32) -> (import::Page, Reads);
    LiveRows live_rows(entry: Entry, block: u32) -> (Option<u64>, Reads);
    StartHistory history(inputs: Vec<Requested>) -> Handle;
    StartScan scan(storage: file::Storage, blocks: BlockSet, direction: Direction, sought: Sought, wanted: Wanted, rows: NonZeroU32) -> (Blocks, Delivery);
    Visit [Clone, Copy] visit(id: Handle, rows: NonZeroU32) -> Delivery;
    BlockHeaders headers(id: Handle, ranges: Vec<Blocks>, direction: Direction) -> (Vec<Vec<u8>>, (u64, u64, u64));
    Extrinsics extrinsics(id: Handle, posted: Vec<(u32, u32)>) -> (Vec<Option<u32>>, Vec<u8>, u64);
    Indexed indexed_from(entry: Entry, occurrence: Occurrence, first: u32) -> Option<u32>;
    IndexSpan index_span(entry: Entry, occurrence: Occurrence, block: u32) -> Blocks;
    Extent kept_extent(entry: Entry, blocks: Blocks, direction: Direction) -> (Blocks, Option<Failure>);
    EncodingRun lookup_encoding_run(entry: Entry, occurrence: Occurrence, block: u32) -> Blocks;
    PrepareLookup prepare_lookup(entry: Entry, occurrence: Occurrence, blocks: BlockSet, direction: Direction) -> Lookup;
    Encoding [Clone, Copy] encoding(id: Handle, block: u32) -> import::LookupDeclarations;
    Sources [Clone, Copy] source_names(id: Handle, block: u32) -> (Blocks, Arc<declared::Definition>);
    Seek seek(id: Handle, prefix: Vec<u8>, direction: Direction) -> ();
    NextPostings [Clone, Copy] postings(id: Handle, rows: NonZeroU32) -> (Vec<(Row, bool)>, u64);
    NextOrdinals [Clone, Copy] ordinals(id: Handle, rows: NonZeroU32) -> (Vec<import::Posting>, u64);
    StateOpen state_open(block: u32, have: Option<[u8; HASH_BYTES]>) -> Opened;
    StateGet state_get(handle: Handle, child: Option<Vec<u8>>, key: Vec<u8>) -> Option<Vec<u8>>;
    StatePage state_page(handle: Handle, child: Option<Vec<u8>>, prefix: Vec<u8>, start: Vec<u8>, bytes: u32) -> (Page, bool);
    StateNode state_node(handle: Handle, child: Option<Vec<u8>>, hash: H256, prefix: (Vec<u8>, Option<u8>)) -> Option<Vec<u8>>;
    Release [Clone, Copy] release(id: Handle) -> ();
}

impl Node {
    fn try_new(
        publication: Publication,
        forms: Arc<Forms>,
        mut budget: Budget,
        pass: Arc<Pass>,
    ) -> Result<Self, Failure> {
        budget.spend(TRANSPORT_BYTES + size_of::<Self>())?;
        let budget = Arc::new(budget);
        let Publication { store, head, clock, reads, open } = publication;
        let clock = match clock {
            Ok(clock) => Ok(clock.reader(budget.charge(0)?)),
            Err(error) => Err(error),
        };
        Ok(Self {
            pass,
            clock,
            store,
            head,
            latest: open.latest,
            forms,
            reads,
            state: None,
            budget,
            next: 0,
            captures: BTreeMap::new(),
        })
    }

    fn view(&self) -> ReadView {
        self.store.read_view().capped(&self.latest)
    }

    fn clock(&self) -> Result<&Clock, Failure> {
        self.clock.as_ref().map_err(Clone::clone)
    }

    fn numbers(&self, request: Numbers, charge: &mut Charge) -> Answer<Numbers> {
        let view = self.view();
        let mut results = Vec::new();
        charge.reserve(&mut results, request.hashes.len())?;
        for (position, hash) in request.hashes.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            results.push(view.finalized_number(&hash)?);
        }
        Ok(results)
    }

    fn require_state_range(&self, request: RequireState, _charge: &Charge) -> Answer<RequireState> {
        let RequireState { blocks } = request;
        Ok(self.view().require_state_range(&self.head, &blocks)?)
    }

    fn require_time(&self, request: RequireTime, _charge: &Charge) -> Answer<RequireTime> {
        let RequireTime { blocks } = request;
        Ok(self.clock()?.require(&blocks)?)
    }

    fn shorter_durations(&self, request: Shorter, _charge: &Charge) -> Answer<Shorter> {
        let Shorter { blocks } = request;
        let mut shorter = false;
        match self.clock()?.shorter_durations(&blocks, |_| {
            shorter = true;
            Ok(())
        }) {
            Ok(()) => Ok(Some(shorter)),
            Err(
                StoreError::MissingTimeCode { first: _, last: _ }
                | StoreError::MissingDuration { block: _, hash: _, conflict: _ },
            ) => Ok(None),
            Err(error) => Err(Failure::from(error)),
        }
    }

    fn gather(&self, request: Gather, charge: &mut Charge) -> Answer<Gather> {
        let Gather { runs } = request;
        let blocks = runs.iter().map(|&(first, last)| {
            usize::try_from(first.abs_diff(last)).expect("a block fits an address") + 1
        });
        let mut times = Vec::new();
        charge.reserve(&mut times, blocks.sum())?;
        self.clock()?.gather(&runs, |time| times.push(time))?;
        Ok(times)
    }

    fn resolve(&self, request: Resolve, charge: &mut Charge) -> Answer<Resolve> {
        let clock = self.clock()?;
        let mut resolved = Vec::new();
        charge.reserve(&mut resolved, request.instants.len())?;
        for (position, (time, written)) in request.instants.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            resolved.push(crate::block::time::resolve(
                clock,
                self.head.header().number,
                time,
                &written,
            )?);
        }
        Ok(resolved)
    }

    fn first_time(&self, request: First, _charge: &Charge) -> Answer<First> {
        let First { blocks, at_least_ms } = request;
        Ok(self.clock()?.first(blocks, |ms| i128::from(ms) >= at_least_ms)?)
    }

    fn declared_names(&self, request: DeclaredNames, charge: &mut Charge) -> Answer<DeclaredNames> {
        let DeclaredNames { kind, states } = request;
        Ok(self.view().names(kind, states, charge)?)
    }

    fn declarations(&self, request: Declared, charge: &mut Charge) -> Answer<Declared> {
        let Declared { kind, pallet, member, through } = request;
        Ok(self.view().declarations(kind, &pallet, &member, through, charge)?)
    }

    fn declaration_runs(&self, request: Runs, charge: &mut Charge) -> Answer<Runs> {
        let Runs { kind, pallet, member, blocks } = request;
        if kind == Kind::Extension {
            crate::probe::count(crate::probe::Site::BodyRead { store: &self.store }, 1);
        }
        Ok(self.view().declaration_runs(kind, &pallet, &member, &blocks, charge)?)
    }

    fn timeline(&self, request: Timeline, charge: &mut Charge) -> Answer<Timeline> {
        let Timeline { kind, pallet, member, blocks } = request;
        Ok(self.view().timeline(kind, &pallet, &member, &blocks, charge)?)
    }

    fn runtime_runs(&self, request: Runtimes, charge: &mut Charge) -> Answer<Runtimes> {
        let Runtimes { blocks } = request;
        Ok(self.view().runtime_runs(&blocks, charge)?)
    }

    fn post_state_runtime(&self, request: PostState, charge: &mut Charge) -> Answer<PostState> {
        let PostState { block } = request;
        Ok(self.view().post_state_runtime(block, charge)?)
    }

    fn selection(&self, request: Selection, _charge: &Charge) -> Answer<Selection> {
        let Selection { block } = request;
        Ok(self.view().selection(block)?)
    }

    fn storage_at(&self, request: Storage, charge: &mut Charge) -> Answer<Storage> {
        let Storage { name, block } = request;
        Ok(self.view().storage_at(&name, block, charge)?)
    }

    fn outers_at(&self, request: Outers, charge: &mut Charge) -> Answer<Outers> {
        let Outers { state, needed } = request;
        let (states, loaded) = self.view().outers(state, needed, charge)?;
        let count = loaded.iter().flatten().count();
        if count > 0 {
            crate::probe::count(crate::probe::Site::OuterRead { store: &self.store }, count);
        }
        Ok((states, loaded))
    }

    fn errors_at(&self, request: Errors, charge: &mut Charge) -> Answer<Errors> {
        let Errors { state } = request;
        Ok(self.view().errors_at(state, charge)?)
    }

    fn executed_codes(&self, request: Executed, charge: &mut Charge) -> Answer<Executed> {
        let Executed { states, blocks } = request;
        let view = self.view();
        let source = view.code_history(&self.head, states, Some(&self.budget))?;
        Ok(declared::executed_codes(&view, &source, &blocks, charge)?)
    }

    fn records(&self, request: RecordBatch, charge: &mut Charge) -> Answer<RecordBatch> {
        let RecordBatch { hashes, metadata } = request;
        let view = self.view();
        let mut rows = Vec::new();
        charge.reserve(&mut rows, hashes.len())?;
        for (position, hash) in hashes.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let mut held = charge.split(0);
            let (version, bytes) = shukuzo_store::runtime::record(
                &view,
                &hash,
                if metadata { Some(&mut held) } else { None },
            )?;
            charge.absorb(held);
            rows.push((RecordedVersion(version), bytes));
        }
        Ok(rows)
    }

    fn point_pairs(&self, request: Pairs, charge: &mut Charge) -> Answer<Pairs> {
        let Pairs { entry, pairs, whole, provenance } = request;
        let mut refs = Vec::new();
        charge.reserve(&mut refs, pairs.len())?;
        refs.extend(pairs.iter().map(|(key, block)| (key.as_deref(), *block)));
        let bytes = if whole { usize::MAX } else { crate::table::BATCH_BYTES };
        Ok(self.view().point_pairs(&self.head, &entry, &refs, provenance, bytes, charge)?)
    }

    fn indexed_from(&self, request: Indexed, _charge: &Charge) -> Answer<Indexed> {
        let Indexed { entry, occurrence, first } = request;
        Ok(import::indexed_from(&self.view(), &self.head, &entry, occurrence, first)?)
    }

    fn index_span(&self, request: IndexSpan, _charge: &Charge) -> Answer<IndexSpan> {
        let IndexSpan { entry, occurrence, block } = request;
        Ok(self.view().index_span(&entry, occurrence, block)?)
    }

    fn kept_extent(&self, request: Extent, _charge: &Charge) -> Answer<Extent> {
        let Extent { entry, blocks, direction } = request;
        let (span, error) = self.view().kept_extent(&self.head, &entry, blocks, direction)?;
        Ok((span, error.map(Failure::from)))
    }

    fn lookup_encoding_run(
        &self,
        request: EncodingRun,
        charge: &mut Charge,
    ) -> Answer<EncodingRun> {
        let EncodingRun { entry, occurrence, block } = request;
        Ok(self.view().lookup_encoding_run(&self.head, &entry, occurrence, block, charge)?)
    }

    fn state(&self, handle: Handle, charge: &mut Charge) -> Result<BlockTrie, Failure> {
        let Some((id, block)) = &self.state else { return Err(Failure::InvalidHandle) };
        if *id != handle {
            return Err(Failure::InvalidHandle);
        }
        Ok(self.view().call_state(&self.head, block, charge)?)
    }

    fn state_get(&self, request: StateGet, charge: &mut Charge) -> Answer<StateGet> {
        let StateGet { handle, child, key } = request;
        let child = child.map(ChildInfo::new_default_from_vec);
        let trie = self.state(handle, charge)?;
        let mut owned = None;
        trie.read_value(child.as_ref(), &key, |value| {
            if let Some(bytes) = value {
                let mut copy = Vec::new();
                charge.reserve(&mut copy, bytes.len())?;
                copy.extend_from_slice(bytes);
                owned = Some(copy);
            }
            Ok::<(), Failure>(())
        })??;
        Ok(owned)
    }

    fn state_page(&self, request: StatePage, charge: &mut Charge) -> Answer<StatePage> {
        let StatePage { handle, child, prefix, start, bytes: limit } = request;
        let child = child.map(ChildInfo::new_default_from_vec);
        let trie = self.state(handle, charge)?;
        // The frame's prefix, the length of the rows and the last flag.
        let mut left = FRAME_BYTES - 2 * size_of::<u32>() - 1;
        let mut wanted = usize::try_from(limit).expect("a page size fits usize").min(FRAME_BYTES);
        let mut first = true;
        let mut rows = Vec::new();
        let mut output = charge.split(0);
        let mut allocation: Result<(), Failure> = Ok(());
        let complete = trie.visit_rows(child.as_ref(), &prefix, &start, charge, |key, value| {
            let bytes = (key, value).encoded_size();
            let payload = key.len() + value.len();
            if !first && (bytes >= left || payload > wanted) {
                return ControlFlow::Break(());
            }
            let mut key_copy = Vec::new();
            let mut value_copy = Vec::new();
            if let Err(error) = output
                .reserve(&mut key_copy, key.len())
                .and_then(|()| output.reserve(&mut value_copy, value.len()))
                .and_then(|()| output.reserve(&mut rows, 1))
            {
                allocation = Err(Failure::from(error));
                return ControlFlow::Break(());
            }
            first = false;
            key_copy.extend_from_slice(key);
            value_copy.extend_from_slice(value);
            rows.push((key_copy, value_copy));
            left = left.saturating_sub(bytes);
            wanted = wanted.saturating_sub(payload);
            ControlFlow::Continue(())
        })?;
        charge.absorb(output);
        allocation?;
        Ok((rows, complete))
    }

    fn state_node(&self, request: StateNode, charge: &mut Charge) -> Answer<StateNode> {
        let StateNode { handle, child, hash, prefix: (bytes, odd) } = request;
        if odd.is_some_and(|byte| byte & 15 != 0) {
            return Err(Failure::Malformed);
        }
        let child = child.map(ChildInfo::new_default_from_vec);
        let trie = self.state(handle, charge)?;
        let value = trie.read_node(child.as_ref(), &hash, &(&bytes, odd), charge)?;
        Ok(value)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "the generated dispatch moves each decoded request into its handler"
    )]
    fn state_open(&mut self, request: StateOpen, charge: &mut Charge) -> Answer<StateOpen> {
        let StateOpen { block, have } = request;
        self.state = None;
        let handle = self.handle()?;
        let mut held = charge.split(0);
        let view = self.view();
        let block = view.state_block(&self.head, block, charge)?;
        let trie = view.call_state(&self.head, &block, &mut held)?;
        let root = *trie.root();
        let selected = trie.code()?;
        let code = selected.code();
        let hash = code.hash();
        let form = if have == Some(hash) {
            None
        } else {
            Some(self.pass.outside(|| (self.forms)(code, charge))?)
        };
        import::check(charge)?;
        charge.grow(code.version().encoded_size())?;
        let version = RecordedVersion(code.version().clone());
        self.state = Some((handle, block));
        Ok(Opened { handle, root, hash, version, form })
    }

    fn extrinsics(&self, request: Extrinsics, charge: &mut Charge) -> Answer<Extrinsics> {
        let Extrinsics { id, posted } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, inputs, Some(&self.budget))?;
        let source = capture.blocks();
        scan::extrinsics(&source, &posted, charge)
    }

    fn handle(&mut self) -> Result<Handle, Failure> {
        let id = Handle(self.next);
        self.next = self.next.checked_add(1).ok_or(Failure::InvalidHandle)?;
        Ok(id)
    }

    /// Keeps `value` with `held`, the charge of what it allocated.
    fn keep<T>(
        &mut self,
        value: T,
        mut held: Charge,
        wrap: fn(Box<T>) -> Capture,
    ) -> Result<Handle, Failure> {
        let id = self.handle()?;
        let entry = shukuzo_store::availability::tree_bytes::<(Handle, Capture, Charge)>(1)?;
        held.grow(size_of::<T>() + entry)?;
        let _ = self.captures.insert(id, (wrap(Box::new(value)), held));
        Ok(id)
    }

    fn history_inputs(&self, id: Handle) -> Result<&Vec<Requested>, Failure> {
        let Some((Capture::History(inputs), _)) = self.captures.get(&id) else {
            return Err(Failure::InvalidHandle);
        };
        Ok(inputs)
    }

    fn definitions(
        &mut self,
        request: StartDefinitions,
        _charge: &Charge,
    ) -> Answer<StartDefinitions> {
        let StartDefinitions { kind, through } = request;
        let view = self.view();
        let validated = declared::Definitions::try_new(&view, kind, through, None)?;
        drop(validated);
        let retained = self.budget.charge(0)?;
        self.keep(
            DefinitionsCursor { kind, through, after: None, done: false, retained },
            self.budget.charge(0)?,
            Capture::Definitions,
        )
    }

    fn next_definitions(
        &mut self,
        request: NextDefinitions,
        charge: &mut Charge,
    ) -> Answer<NextDefinitions> {
        let NextDefinitions { id, limit } = request;
        let view = self.view();
        let Some((Capture::Definitions(cursor), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        if cursor.done {
            return Ok(Vec::new());
        }
        let after = cursor.after.as_ref().map(|(pallet, member, end)| declared::Resume {
            pallet: pallet.as_str(),
            member: member.as_str(),
            end: *end,
        });
        let mut reader =
            declared::Definitions::try_new(&view, cursor.kind, cursor.through, after.as_ref())?;
        let mut rows = Vec::new();
        let max_rows = usize::try_from(limit.get()).expect("definition page fits usize");
        // Bound: consumes at most `max_rows` runs starting strictly after `cursor.after`.
        for _ in 0..max_rows {
            let mut held = charge.split(0);
            let Some(run) = reader.next_run(&mut held)? else {
                cursor.done = true;
                break;
            };
            let (pallet, member) = run.name();
            let value = match run.reason() {
                Some(reason) => Err(reason.clone()),
                None => Ok(run.definition(&mut held)?),
            };
            charge.reserve(&mut rows, 1)?;
            charge.grow(pallet.len() + member.len())?;
            charge.absorb(held);
            rows.push(NameRun {
                pallet: String::from(pallet),
                member: String::from(member),
                states: run.states().clone(),
                value,
            });
        }
        if let Some(last) = rows.last() {
            cursor.retained.resize(last.pallet.len() + last.member.len())?;
            cursor.after = Some((last.pallet.clone(), last.member.clone(), *last.states.end()));
        }
        Ok(rows)
    }

    fn layouts(&mut self, request: Layouts, charge: &mut Charge) -> Answer<Layouts> {
        let Layouts { id, values } = request;
        let view = self.view();
        let Some((Capture::Definitions(cursor), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        let reader = declared::Definitions::try_new(&view, cursor.kind, cursor.through, None)?;
        let mut rows = Vec::new();
        charge.reserve(&mut rows, values.len())?;
        for (position, LayoutRequest { needed, states, usage }) in values.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let mut held = charge.split(0);
            let layout = reader.layout(needed, &states, usage, &mut held)?;
            charge.absorb(held);
            rows.push(layout);
        }
        Ok(rows)
    }

    fn as_of_rows(&self, request: AsOf, charge: &mut Charge) -> Answer<AsOf> {
        let AsOf { entry, block, prefixes, after, columns, rows } = request;
        Ok(self.view().as_of_rows(
            &self.head,
            entry,
            block,
            Arc::from(prefixes),
            after.as_deref(),
            columns,
            scan::size(rows).get(),
            crate::table::BATCH_BYTES,
            charge,
        )?)
    }

    fn stored_rows(&self, request: StoredRows, _charge: &Charge) -> Answer<StoredRows> {
        let StoredRows { entry, block } = request;
        Ok(self.view().stored_rows(&entry, block)?)
    }

    fn live_rows(&self, request: LiveRows, charge: &mut Charge) -> Answer<LiveRows> {
        let LiveRows { entry, block } = request;
        Ok(self.view().live_rows(&self.head, &entry, block, charge)?)
    }

    fn history(&mut self, request: StartHistory, charge: &mut Charge) -> Answer<StartHistory> {
        let StartHistory { inputs } = request;
        let view = self.view();
        drop(view.history(&self.head, &inputs, Some(&self.budget))?);
        let id = self.handle()?;
        let entry = shukuzo_store::availability::tree_bytes::<(Handle, Capture, Charge)>(1)?;
        let mut held = charge.split(charge.bytes());
        held.grow(entry)?;
        let _ = self.captures.insert(id, (Capture::History(inputs), held));
        Ok(id)
    }

    /// Scans the part of the blocks at which the store keeps the entry that holds the first of them
    /// in reading order, and answers it with the first delivery. Where no part holds that block, its
    /// read refuses it. Only a scan with blocks left to read is kept.
    fn scan(&mut self, request: StartScan, charge: &mut Charge) -> Answer<StartScan> {
        let StartScan { storage, blocks, direction, sought, wanted, rows } = request;
        let mut held = charge.split(charge.bytes());
        let (file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = &storage;
        let view = self.view();
        let input = scan::requested(entry, blocks.hull());
        let history =
            view.history(&self.head, core::slice::from_ref(&input), Some(&self.budget))?;
        let first = crate::history::first(&input.blocks, direction);
        let mut covered = first..=first;
        history.visit_kept(entry, input.blocks.clone(), |part| {
            if part.contains(&first) {
                covered = part;
            }
        })?;
        let mut blocks = blocks.within(&covered);
        history.require(&input.entries, blocks.hull(), None)?;
        let prefixes = match sought {
            Sought::Keys(keys) => {
                let mut written = BlockSet::default();
                for (position, key) in keys.iter().enumerate() {
                    import::check_batch(charge, position)?;
                    // reason: the set holds what the keys' ranges have in common once.
                    let mut scratch = charge.split(0);
                    let hull = blocks.hull();
                    let ranges =
                        view.key_write_ranges(&self.head, entry, key, &hull, &mut scratch)?;
                    written = written.union(&ranges.into_iter().collect());
                }
                blocks = blocks.intersect(&written);
                held.grow(blocks.encoded_size())?;
                keys
            }
            Sought::Prefixes(prefixes) => prefixes,
        };
        let position = self.budget.charge(0)?;
        let mut scan = Scan::new(storage, blocks, direction, prefixes, wanted, position);
        let mut delivery = scan.visit(&history, &self.budget, rows, charge)?;
        if !scan.ended() {
            delivery.rest = Some(self.keep(scan, held, Capture::Scan)?);
        }
        Ok((covered, delivery))
    }

    fn visit(&mut self, request: Visit, charge: &mut Charge) -> Answer<Visit> {
        let Visit { id, rows } = request;
        let view = self.view();
        let Some((Capture::Scan(scan), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        let input = scan.input();
        let history =
            view.history(&self.head, core::slice::from_ref(&input), Some(&self.budget))?;
        let mut next = scan.visit(&history, &self.budget, rows, charge)?;
        if scan.ended() {
            let _ = self.captures.remove(&id);
        } else {
            next.rest = Some(id);
        }
        Ok(next)
    }

    fn headers(&self, request: BlockHeaders, charge: &mut Charge) -> Answer<BlockHeaders> {
        let BlockHeaders { id, ranges, direction } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, inputs, Some(&self.budget))?;
        let blocks = capture.blocks();
        scan::headers(&blocks, ranges, direction, charge)
    }

    fn prepare_lookup(
        &mut self,
        request: PrepareLookup,
        charge: &mut Charge,
    ) -> Answer<PrepareLookup> {
        let PrepareLookup { entry, occurrence, blocks, direction } = request;
        let view = self.view();
        let (index, refusal) = view.prepare_lookup(
            &self.head,
            entry.clone(),
            occurrence,
            blocks.hull(),
            direction,
            &self.budget,
        )?;
        let held = index.blocks();
        let refusal = refusal.filter(|_| blocks.follows(&held, direction)).map(Failure::from);
        let blocks = blocks.within(&held);
        let span = blocks.hull();
        let postings = Postings::new(entry, occurrence, blocks, direction);
        let id = self.keep(postings, charge.split(charge.bytes()), Capture::Postings)?;
        Ok(Lookup { id, blocks: span, refusal })
    }

    fn encoding(&mut self, request: Encoding, charge: &mut Charge) -> Answer<Encoding> {
        let Encoding { id, block } = request;
        let view = self.view();
        let Some((Capture::Postings(capture), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        capture.declarations(&view, &self.head, &self.budget, block, charge)
    }

    fn source_names(&mut self, request: Sources, charge: &mut Charge) -> Answer<Sources> {
        let Sources { id, block } = request;
        let view = self.view();
        let Some((Capture::Postings(capture), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        capture.source_names(&view, &self.head, &self.budget, block, charge)
    }

    fn seek(&mut self, request: Seek, _charge: &Charge) -> Answer<Seek> {
        let Seek { id, prefix, direction } = request;
        let Some((Capture::Postings(capture), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        capture.seek(prefix, direction, &self.budget)
    }

    fn postings(&mut self, request: NextPostings, charge: &mut Charge) -> Answer<NextPostings> {
        let NextPostings { id, rows } = request;
        let view = self.view();
        let Some((Capture::Postings(capture), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        capture.next(&view, &self.head, &self.budget, rows, charge)
    }

    fn ordinals(&mut self, request: NextOrdinals, charge: &mut Charge) -> Answer<NextOrdinals> {
        let NextOrdinals { id, rows } = request;
        let view = self.view();
        let Some((Capture::Postings(capture), _)) = self.captures.get_mut(&id) else {
            return Err(Failure::InvalidHandle);
        };
        capture.ordinals(&view, &self.head, &self.budget, rows, charge)
    }

    fn release(&mut self, request: Release, _charge: &Charge) -> Answer<Release> {
        let Release { id } = request;
        self.captures.remove(&id).map(|_| ()).ok_or(Failure::InvalidHandle)
    }
}
