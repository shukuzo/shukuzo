//! One statement, one socket. The node serves bounded stateless requests without pinning views.

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::fd::AsFd as _;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use arrow_flight::FlightData;
use datafusion::common::DataFusionError;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Decode, Encode};
use parking_lot::Mutex;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{self, Kind};
use shukuzo_store::file::{self, Row};
use shukuzo_store::finality::Finalized;
use shukuzo_store::frame::{self, FrameError, Frames, Pass, Wire};
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::runtime::RecordedVersion;
use shukuzo_store::{Clock, ReadView, Store, StoreError};
use sp_core::H256;
use sp_runtime::generic::BlockId;
use tonic::{Code, Status};

pub use crate::tables::HeadCode;

mod remote;
pub mod scan;
mod state;
pub use remote::{Calls, Cursor, Remote};
pub use state::{Forms, Opened, ReadGate};

#[cfg(test)]
pub(crate) mod tests;

use scan::{Batch, Postings, Progress, Scan, Version};

/// One frame, including the length and continuation flags.
pub const FRAME_BYTES: usize = frame::FRAME_BYTES;
/// Largest request, including its length.
pub const MAX_REQUEST_BYTES: usize = 4 << 20;
/// Socket buffers, page tables, one wire frame, and up to three encoded result messages in flight
/// across tonic, hyper's `buffered_data`, and h2's queued stream buffers.
const TRANSPORT_BYTES: usize = (2 << 20) + FRAME_BYTES + 3 * crate::flight::MAX_RESULT_BYTES;
/// Store reader cursors, open state, and bounded requests within one call (at least the prior
/// ~29.9 MiB per-call reader share).
const READER_BYTES: usize = 30 << 20;
/// One call's node and kernel allowance: transport + one charged result message + store readers.
pub const CALL_BYTES: usize = TRANSPORT_BYTES + crate::flight::MAX_RESULT_BYTES + READER_BYTES;
/// Maximum SCALE-encoded task frame sent from the serving child to the node.
const MAX_TASK_FRAME_BYTES: usize = crate::flight::MAX_MESSAGE_BYTES + (1 << 10);
/// Maximum SCALE-encoded worker-to-node call frame carrying up to one `MAX_RESULT_BYTES` batch.
const MAX_CALL_FRAME_BYTES: usize = crate::flight::MAX_RESULT_BYTES + (1 << 10);

type Blocks = RangeInclusive<u32>;
type Reads = Vec<import::cursor::FileReads>;
type Names = BTreeMap<String, BTreeSet<String>>;
type Declarations = Vec<(u32, declared::Held)>;
type Records = Vec<(RecordedVersion, Option<Vec<u8>>)>;
type Times = Vec<Option<i64>>;
type Page = Batch<(Vec<u8>, Vec<u8>)>;

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
mod tags;
pub use tags::{AnswerFrame, Failure, FlightFrame, QueryPayload, Task, Terminal};

/// A reader's handle, local to one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub struct Handle(u32);

impl From<FrameError> for Failure {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Closed => Self::Closed,
            FrameError::Io(io_error) => Self::from(io_error),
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

impl From<rustix::io::Errno> for Failure {
    fn from(error: rustix::io::Errno) -> Self {
        Self::from(io::Error::from_raw_os_error(error.raw_os_error()))
    }
}

impl From<io::Error> for Failure {
    fn from(error: io::Error) -> Self {
        if matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::UnexpectedEof
        ) {
            return Self::Closed;
        }
        Self::Status { code: i32::from(Code::Internal), message: format!("{error}") }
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
            Self::Malformed => DataFusionError::Internal(String::from("malformed statement frame")),
            Self::Closed => DataFusionError::Internal(String::from("statement socket closed")),
            Self::Oversized => DataFusionError::ResourcesExhausted(format!(
                "statement request exceeds {MAX_REQUEST_BYTES} bytes"
            )),
            Self::InvalidHandle => {
                DataFusionError::Internal(String::from("invalid statement handle"))
            }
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
    /// Code and pallets of the selected head, or the failure a typed relation must report.
    pub code: Result<Option<HeadCode>, Failure>,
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
const HASH_BYTES: usize = 32;

/// Initialization message sent to a zygote on its declaration socket.
#[derive(Debug, Decode, Encode)]
pub(crate) struct Init {
    pub ss58_format: Option<u16>,
    pub open: Option<Open>,
    pub head_form_hash: Option<[u8; HASH_BYTES]>,
}

#[derive(Encode)]
struct InitRef<'open> {
    ss58_format: Option<u16>,
    open: Option<&'open Open>,
    head_form_hash: Option<[u8; HASH_BYTES]>,
}

/// Decoded zygote declaration initialization received from the node.
pub(crate) struct DeclarationInit {
    pub ss58_format: Option<u16>,
    pub client: Option<Client>,
    pub head_form: Option<([u8; HASH_BYTES], std::fs::File)>,
}

/// Opening work assignment sent to a forked worker on its call socket.
#[derive(Debug, Decode, Encode)]
pub(crate) struct Work {
    pub open: Open,
    pub task: Task,
}

#[derive(Encode)]
struct WorkRef<'open> {
    open: &'open Open,
    task: &'open Task,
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
        send_sized(&mut self.0, task, MAX_TASK_FRAME_BYTES)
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
    match wire.read_raw()? {
        Ok(bytes) => Ok(frame::decode_reply(&bytes)?),
        Err(error_bytes) => Err(frame::decode_error::<Failure>(&error_bytes)?),
    }
}

fn send_sized<R: Encode>(wire: &mut Wire, request: &R, max_bytes: usize) -> Result<(), Failure> {
    let encoded = request.encode();
    if frame::check_request_len(encoded.len(), max_bytes).is_err() {
        // reason: the peer socket may already be closed; returning Oversized ends the call either way.
        wire.socket().shutdown(std::net::Shutdown::Both).unwrap_or(());
        return Err(Failure::Oversized);
    }
    wire.send_raw(&encoded, max_bytes)?;
    Ok(())
}

fn call_wire<T: Decode, R: Encode>(wire: &mut Wire, request: &R) -> Result<T, Failure> {
    send_sized(wire, request, MAX_REQUEST_BYTES)?;
    crate::probe::count(crate::probe::Site::Request { socket: wire.socket() }, 1);
    read_answer(wire)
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
    open: Open,
    wire: Mutex<Wire>,
}

impl Client {
    /// Reads the opening message. An empty publication has no head.
    pub fn connect(socket: UnixStream) -> Result<Option<Self>, Failure> {
        let mut wire = Wire::new(socket);
        Ok(read_answer::<Option<Open>>(&mut wire)?
            .map(|open| Self { open, wire: Mutex::new(wire) }))
    }

    /// Reads the zygote declaration initialization, plus any pre-compiled head form fd.
    pub(crate) fn connect_declaration(socket: UnixStream) -> Result<DeclarationInit, Failure> {
        let mut wire = Wire::new(socket);
        let init: Init = read_answer(&mut wire)?;
        let head_form = match init.head_form_hash {
            Some(hash) => Some((hash, std::fs::File::from(wire.receive_descriptor()?))),
            None => None,
        };
        let client = init.open.map(|open| Self { open, wire: Mutex::new(wire) });
        Ok(DeclarationInit { ss58_format: init.ss58_format, client, head_form })
    }

    /// Reads the statement assignment for one forked worker call.
    pub(crate) fn connect_work(socket: UnixStream) -> Result<(Self, Task), Failure> {
        let mut wire = Wire::new(socket);
        let work: Work = read_answer(&mut wire)?;
        Ok((Self { open: work.open, wire: Mutex::new(wire) }, work.task))
    }

    /// The immutable facts received at the start of the call.
    pub const fn open(&self) -> &Open {
        &self.open
    }

    /// Sends one encoded `FlightData` message to the node and awaits backpressure credit.
    pub(crate) fn send_flight_data(&self, data: &FlightData) -> Result<(), Failure> {
        let mut wire = self.wire.lock();
        let frame =
            WorkerFrame::Answer(AnswerFrame::FlightData(FlightFrame::from_flight_data(data)));
        send_sized(&mut wire, &frame, MAX_CALL_FRAME_BYTES)?;
        read_answer(&mut wire)
    }

    /// Sends the final answer frame of a statement call to the node.
    pub(crate) fn send_terminal(&self, terminal: Terminal) -> Result<(), Failure> {
        let mut wire = self.wire.lock();
        let frame = WorkerFrame::Answer(AnswerFrame::End(terminal));
        send_sized(&mut wire, &frame, MAX_CALL_FRAME_BYTES)
    }
}

macro_rules! collect_pallets {
    ($native:ident) => {
        $native
            .pallets
            .iter()
            .map(|pallet| {
                let entries = match pallet.storage.as_ref() {
                    Some(storage) => {
                        storage.entries.iter().map(|entry| entry.name.clone()).collect()
                    }
                    None => Vec::new(),
                };
                (pallet.name.clone(), entries)
            })
            .collect()
    };
}

fn declared_pallets(
    metadata: &RuntimeMetadata,
) -> Result<Vec<(String, Vec<String>)>, DataFusionError> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "only V14 to V16 carry portable metadata")]
    match metadata {
        RuntimeMetadata::V14(native) => Ok(collect_pallets!(native)),
        RuntimeMetadata::V15(native) => Ok(collect_pallets!(native)),
        RuntimeMetadata::V16(native) => Ok(collect_pallets!(native)),
        _ => Err(DataFusionError::Plan(String::from("typed relations require portable metadata"))),
    }
}

fn execution_code(view: &ReadView, head: &Finalized) -> Result<Option<HeadCode>, DataFusionError> {
    let history = view.first_history_point().map_err(crate::error::external("tables"))?
        ..=head.header().number;
    let selection = if history.is_empty() {
        None
    } else {
        let (parent, call_state) = shukuzo_store::code::state(head.header().number);
        let captured = view
            .code_history(head, parent..=parent, call_state, None)
            .map_err(crate::error::external("tables"))?;
        let source = captured.sources().next().and_then(|(_, source)| source);
        match source {
            Some(source) => source.prepare(call_state).map_err(crate::error::external("tables"))?,
            None => None,
        }
    };
    match selection {
        Some(selection) => {
            let hash = selection.code().hash();
            let metadata = selection.code().metadata().map_err(crate::error::external("tables"))?;
            let pallets = declared_pallets(&metadata.original().1)?;
            Ok(Some(HeadCode { hash, pallets }))
        }
        None => Ok(None),
    }
}

struct PointCursor {
    entry: Entry,
    block: u32,
    prefix: Vec<u8>,
    rows: NonZeroU32,
    provenance: Provenance,
    after: Option<Vec<u8>>,
    done: bool,
    retained: Charge,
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
    Rows(Box<PointCursor>),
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
    state: Option<(Handle, u32)>,
    budget: Arc<Budget>,
    next: u32,
    captures: BTreeMap<Handle, (Capture, Charge)>,
}

/// The node computes a head's facts once and drops its [`ReadView`] before serving requests.
#[derive(Clone)]
pub struct Publication {
    store: Arc<Store>,
    head: Finalized,
    latest: (u32, H256),
    clock: Result<Arc<Clock>, Failure>,
    open: Arc<Open>,
    forms: Arc<Forms>,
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
        forms: Arc<Forms>,
        reads: ReadGate,
    ) -> Result<Option<Self>, Failure> {
        let Some(at) = view.finalized(requested)? else { return Ok(None) };
        let store = Arc::clone(view.store());
        let chain = store.chain();
        let head = at.header();
        let latest = view.head().ok_or(StoreError::MissingHead)?;
        let clock = view.clock().map_err(Failure::from);
        let code = match execution_code(&view, &at) {
            Ok(code) => Ok(code),
            Err(failure) => {
                let block = head.number;
                Err(Failure::from(failure.context(format!("runtime metadata at block {block}"))))
            }
        };
        let open = Open {
            head: head.clone(),
            code,
            latest,
            revision: view.revision(),
            declaration_key: view.declaration_key(head.number)?,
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
        Ok(Some(Self { store, head: at, latest, clock, open: Arc::new(open), forms, reads }))
    }

    /// Hash of the selected finalized head block.
    pub fn head_hash(&self) -> H256 {
        self.head.hash()
    }

    /// Number and hash of the selected finalized head block.
    pub fn head(&self) -> (u32, H256) {
        (self.head.header().number, self.head.hash())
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
pub fn forms_for<S: Send + Sync + 'static>(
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

/// Serves one zygote's declaration load until it finishes and closes `socket`.
pub fn serve_declaration(
    socket: UnixStream,
    store: &Arc<Store>,
    reads: ReadGate,
) -> Result<(), Failure> {
    let socket = Arc::new(socket);
    let ss58_format = store.chain().ss58_format().map(u16::from);
    let mut frames = Frames::new(Arc::clone(&socket), |sock| sock);
    let forms = forms_for(store, &socket, |sock| sock);
    let publication = match Publication::capture(store.read_view(), None, forms, reads) {
        Ok(publication) => publication,
        Err(error) => {
            drop(send_reply(&mut frames, &Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    let Some(publication) = publication else {
        return send_reply(
            &mut frames,
            &Ok(InitRef { ss58_format, open: None, head_form_hash: None }),
        );
    };
    let head_form = match &publication.open.code {
        Ok(Some(code)) => match wait_worker_form(store, &code.hash, &socket) {
            Ok(file) => Some((code.hash, file)),
            Err(failure) => {
                drop(send_reply(&mut frames, &Err::<(), _>(failure.clone())));
                return Err(failure);
            }
        },
        Ok(None) | Err(_) => None,
    };
    let reader = Arc::clone(&socket);
    let budget = frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(&socket));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let mut node = match Node::try_new(publication, budget, pass) {
        Ok(node) => node,
        Err(error) => {
            drop(send_reply(&mut frames, &Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    frames.reply_with_fd::<_, Failure>(
        Ok(&InitRef {
            ss58_format,
            open: Some(open.as_ref()),
            head_form_hash: head_form.as_ref().map(|(hash, _)| *hash),
        }),
        head_form.as_ref().map(|(_, file)| file.as_fd()),
    )?;
    drop(head_form);
    // Bound: one declaration request per iteration until the zygote closes its socket.
    loop {
        let mut charge = node.budget.charge(0)?;
        let request =
            match frame::read_request::<WorkerFrame>(&reader, MAX_REQUEST_BYTES, &mut charge) {
                Ok(Some(WorkerFrame::Request(request))) => request,
                Ok(Some(WorkerFrame::Answer(_))) => return Err(Failure::Malformed),
                Ok(None) => return Ok(()),
                Err(FrameError::Limit) => {
                    return send_reply(&mut frames, &Err::<(), _>(Failure::Limit));
                }
                Err(error) => return Err(Failure::from(error)),
            };
        request.dispatch(&mut node, &mut frames, &mut charge)?;
    }
}

/// Serves one leased Flight worker call between the serving child's `client` socket and the
/// SQL worker's `worker` socket.
///
/// Reads one [`Task`] from `client`, sends `Work` to `worker`, answers every worker store request
/// from `publication` inside `CALL_BYTES`, and forwards every [`AnswerFrame`] straight to `client`
/// before acknowledging each `FlightData` frame to the worker so backpressure flows end to end.
pub fn serve_flight_call<S: Send + Sync + 'static>(
    worker: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    client: &Arc<UnixStream>,
    in_transit: Option<UnixStream>,
    publication: Publication,
) -> Result<(), Failure> {
    let mut worker_frames = Frames::new(Arc::clone(&worker), stream);
    let mut answer_frames = Frames::new(Arc::clone(client), |sock| sock);
    let reader = Arc::clone(&worker);
    let budget = worker_frames
        .budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(stream(&worker)));
    let open = Arc::clone(&publication.open);
    let pass = worker_frames.pass();
    let mut node = match Node::try_new(publication, budget, pass) {
        Ok(node) => node,
        Err(error) => {
            send_answer_failure(&mut answer_frames, &error);
            return Ok(());
        }
    };
    let Some(task) = read_flight_task(&node, client, in_transit, &mut answer_frames) else {
        return Ok(());
    };
    send_reply(&mut worker_frames, &Ok(WorkRef { open: open.as_ref(), task: &task }))?;
    drop(task);
    // Bound: one store request or answer frame per iteration until EOF, terminal frame, or cancel.
    loop {
        let mut charge = match node.budget.charge(0) {
            Ok(charge) => charge,
            Err(error) => {
                send_answer_failure(&mut answer_frames, &Failure::from(error));
                return Ok(());
            }
        };
        let frame =
            frame::read_request::<WorkerFrame>(stream(&reader), MAX_CALL_FRAME_BYTES, &mut charge);
        if !handle_flight_frame(
            frame,
            &mut node,
            client,
            &mut worker_frames,
            &mut answer_frames,
            charge,
        ) {
            return Ok(());
        }
    }
}

fn read_flight_task(
    node: &Node,
    client: &UnixStream,
    in_transit: Option<UnixStream>,
    answer_frames: &mut Frames<UnixStream>,
) -> Option<Task> {
    let mut task_charge = match node.budget.charge(0) {
        Ok(charge) => charge,
        Err(error) => {
            send_answer_failure(answer_frames, &Failure::from(error));
            return None;
        }
    };
    let received = frame::read_request::<Task>(client, MAX_TASK_FRAME_BYTES, &mut task_charge);
    // Drop the in-transit peer FD once the serving child has received it and written Task.
    drop(in_transit);
    match received {
        Ok(Some(task)) => Some(task),
        Ok(None) | Err(FrameError::Closed) => None,
        Err(error) => {
            send_answer_failure(answer_frames, &Failure::from(error));
            None
        }
    }
}

fn handle_flight_frame<S: Send + Sync + 'static>(
    frame: Result<Option<WorkerFrame>, FrameError>,
    node: &mut Node,
    client: &UnixStream,
    worker_frames: &mut Frames<S>,
    answer_frames: &mut Frames<UnixStream>,
    mut charge: Charge,
) -> bool {
    match frame {
        Ok(None) | Err(FrameError::Closed) => false,
        Ok(Some(WorkerFrame::Request(request))) => {
            dispatch_call_request(request, node, worker_frames, answer_frames, &mut charge)
        }
        Ok(Some(WorkerFrame::Answer(answer @ AnswerFrame::FlightData(_)))) => {
            if send_reply(answer_frames, &Ok::<&AnswerFrame, Failure>(&answer)).is_err() {
                return false;
            }
            drop(answer);
            drop(charge);
            let mut ack = [0_u8; 1];
            let mut peer = client;
            io::Read::read_exact(&mut peer, &mut ack).is_ok()
                && send_reply(worker_frames, &Ok(())).is_ok()
        }
        Ok(Some(WorkerFrame::Answer(answer @ AnswerFrame::End(_)))) => {
            // reason: the serving child may have closed its socket right as the terminal frame arrived.
            send_reply(answer_frames, &Ok::<&AnswerFrame, Failure>(&answer)).unwrap_or(());
            false
        }
        Err(error) => {
            let failure = Failure::from(error);
            if matches!(failure, Failure::Limit) {
                // reason: best-effort Limit reply before closing the call on exhaustion.
                send_reply(worker_frames, &Err::<(), _>(Failure::Limit)).unwrap_or(());
            }
            send_answer_failure(answer_frames, &failure);
            false
        }
    }
}

fn dispatch_call_request<S: Send + Sync + 'static>(
    request: Request,
    node: &mut Node,
    worker_frames: &mut Frames<S>,
    answer_frames: &mut Frames<UnixStream>,
    charge: &mut Charge,
) -> bool {
    let Err(error) = request.dispatch(node, worker_frames, charge) else { return true };
    if !matches!(error, Failure::Closed) {
        send_answer_failure(answer_frames, &error);
    }
    false
}

fn send_answer_failure(answer_frames: &mut Frames<UnixStream>, error: &Failure) {
    // reason: best-effort failure frame; the serving child may have already disconnected.
    send_reply(answer_frames, &Err::<&AnswerFrame, _>(error.clone())).unwrap_or(());
}

/// Serves one call. Every store request drops its view and cursors before writing reply frames.
pub fn serve<S: Send + Sync + 'static>(
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    publication: Option<Publication>,
) -> Result<(), Failure> {
    let mut frames = Frames::new(Arc::clone(&socket), stream);
    let Some(publication) = publication else {
        return send_reply(&mut frames, &Ok(None::<Open>));
    };
    let reader = Arc::clone(&socket);
    let budget =
        frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(stream(&socket)));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let mut node = match Node::try_new(publication, budget, pass) {
        Ok(node) => node,
        Err(error) => return send_reply(&mut frames, &Err::<(), _>(error)),
    };
    send_reply(&mut frames, &Ok(Some(open.as_ref())))?;
    // Bound: one request per iteration, until the worker closes its socket.
    loop {
        let mut charge = node.budget.charge(0)?;
        let request = match frame::read_request::<WorkerFrame>(
            stream(&reader),
            MAX_REQUEST_BYTES,
            &mut charge,
        ) {
            Ok(Some(WorkerFrame::Request(request))) => request,
            Ok(Some(WorkerFrame::Answer(_))) => return Err(Failure::Malformed),
            Ok(None) => return Ok(()),
            Err(FrameError::Limit) => {
                return send_reply(&mut frames, &Err::<(), _>(Failure::Limit));
            }
            Err(error) => return Err(Failure::from(error)),
        };
        request.dispatch(&mut node, &mut frames, &mut charge)?;
    }
}

/// A name's declaration for a contiguous run of states.
#[derive(Debug, Decode, Encode)]
pub struct NameRun<Name, Reason> {
    /// Pallet containing the declaration.
    pub pallet: Name,
    /// Member name.
    pub member: Name,
    /// States in which the declaration holds.
    pub states: Blocks,
    /// The declared value or the reason it could not be read.
    pub value: Result<declared::Definition, Reason>,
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
    (@call StateOpen $client:ident, $args:ident) => { open_state_client($client, $args) };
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
            $(#[doc = concat!("Reads `", stringify!($name), "` from this statement's publication.")]
            pub fn $name(&self, $($arg: $ty),*) -> Result<$reply, Failure> {
                let args = $variant { $($arg),* };
                requests!(@call $variant self, args)
            })*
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
    Headers finalized(blocks: Vec<u32>) -> Vec<Option<Header>>;
    RequireState require_state_range(blocks: Blocks) -> ();
    RequireTime require_time(blocks: Blocks) -> ();
    Shorter shorter_durations(blocks: Blocks) -> bool;
    Gather gather(blocks: Vec<u32>) -> Times;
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
    NextDefinitions [Clone, Copy] next_definitions(id: Handle, limit: NonZeroU32) -> Batch<NameRun<String, declared::Unread>>;
    Layouts layouts(id: Handle, values: Vec<LayoutRequest>) -> Vec<Option<(u32, [Option<Stored>; 2])>>;
    Executed executed_codes(states: Blocks, blocks: Blocks) -> Vec<declared::Execution>;
    RecordBatch records(hashes: Vec<[u8; 32]>, metadata: bool) -> Records;
    Point require_point(entry: Entry, block: u32) -> u32;
    Pairs point_pairs(entry: Entry, pairs: Vec<(Option<Vec<u8>>, u32)>, provenance: Provenance) -> (Vec<Option<Row>>, Reads);
    Writes key_write_ranges(entry: Entry, key: Vec<u8>, blocks: Blocks) -> Vec<Blocks>;
    AsOf as_of_rows(entry: Entry, block: u32, prefix: Vec<u8>, rows: NonZeroU32, provenance: Provenance) -> Handle;
    NextPoint [Clone, Copy] next_point(id: Handle) -> Option<(Vec<Row>, Reads)>;
    StartHistory history(inputs: Vec<Requested>) -> Handle;
    Kept kept(id: Handle, entry: Entry, blocks: Blocks) -> Batch<Blocks>;
    Require require(id: Handle, entries: BTreeSet<Entry>, blocks: Blocks) -> ();
    StartScan scan(id: Handle, storage: file::Storage, blocks: Blocks, direction: Direction, prefix: Option<Vec<u8>>) -> Handle;
    Visit [Clone, Copy] visit(id: Handle, rows: NonZeroU32) -> (Batch<Version<Vec<u8>>>, Progress<Reads>);
    Count [Clone, Copy] count_storage(id: Handle, rows: NonZeroU32) -> (Option<u64>, Reads);
    BlockHeaders headers(id: Handle, ranges: Vec<Blocks>, direction: Direction) -> (Batch<Vec<u8>>, (u64, u64, u64));
    BlockBodies bodies(id: Handle, blocks: Vec<u32>) -> (Vec<Option<Vec<Vec<u8>>>>, u64);
    Indexed indexed_from(entry: Entry, occurrence: Occurrence, first: u32) -> Option<u32>;
    IndexSpan index_span(entry: Entry, occurrence: Occurrence, block: u32) -> Blocks;
    Extent kept_extent(entry: Entry, blocks: Blocks, direction: Direction) -> (Blocks, Option<Failure>);
    EncodingRun lookup_encoding_run(entry: Entry, occurrence: Occurrence, block: u32) -> Blocks;
    PrepareLookup prepare_lookup(entry: Entry, occurrence: Occurrence, blocks: Blocks, direction: Direction) -> Lookup;
    Encoding [Clone, Copy] encoding(id: Handle, block: u32) -> import::LookupDeclarations;
    Sources [Clone, Copy] source_names(id: Handle, block: u32) -> (Blocks, Arc<declared::Definition>);
    Seek seek(id: Handle, prefix: Vec<u8>, direction: Direction) -> ();
    NextPostings [Clone, Copy] postings(id: Handle, rows: NonZeroU32) -> (Batch<(Row, bool)>, u64);
    StateOpen state_open(block: u32, have: Option<[u8; 32]>) -> Opened;
    StateGet state_get(handle: Handle, child: Option<Vec<u8>>, key: Vec<u8>) -> Option<Vec<u8>>;
    StatePage state_page(handle: Handle, child: Option<Vec<u8>>, prefix: Vec<u8>, start: Vec<u8>, bytes: u32) -> (Page, bool);
    StateNode state_node(handle: Handle, child: Option<Vec<u8>>, hash: H256, prefix: (Vec<u8>, Option<u8>)) -> Option<Vec<u8>>;
    Release [Clone, Copy] release(id: Handle) -> ();
}

impl Node {
    fn try_new(
        publication: Publication,
        mut budget: Budget,
        pass: Arc<Pass>,
    ) -> Result<Self, Failure> {
        budget.spend(TRANSPORT_BYTES + size_of::<Self>())?;
        let budget = Arc::new(budget);
        let Publication { store, head, latest, clock, forms, reads, open: _ } = publication;
        let clock = match clock {
            Ok(clock) => Ok(clock.reader(budget.charge(0)?)),
            Err(error) => Err(error),
        };
        Ok(Self {
            pass,
            clock,
            store,
            head,
            latest,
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
        drop(view);
        Ok(results)
    }

    fn finalized(&self, request: Headers, charge: &mut Charge) -> Answer<Headers> {
        let view = self.view();
        let mut results = Vec::new();
        charge.reserve(&mut results, request.blocks.len())?;
        for (position, block) in request.blocks.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let at = view.finalized(Some(&BlockId::Number(block)))?;
            let header = at.map(|finalized| finalized.header().clone());
            if let Some(header) = &header {
                charge.grow(header.encoded_size())?;
            }
            results.push(header);
        }
        drop(view);
        Ok(results)
    }

    fn require_state_range(&self, request: RequireState, _charge: &Charge) -> Answer<RequireState> {
        let RequireState { blocks } = request;
        let view = self.view();
        let result = view.require_state_range(&self.head, &blocks);
        drop(view);
        Ok(result?)
    }

    fn require_time(&self, request: RequireTime, _charge: &Charge) -> Answer<RequireTime> {
        let RequireTime { blocks } = request;
        Ok(self.clock()?.require(&blocks)?)
    }

    fn shorter_durations(&self, request: Shorter, _charge: &Charge) -> Answer<Shorter> {
        let Shorter { blocks } = request;
        let mut shorter = false;
        self.clock()?.shorter_durations(&blocks, |_| {
            shorter = true;
            Ok(())
        })?;
        Ok(shorter)
    }

    fn gather(&self, request: Gather, charge: &mut Charge) -> Answer<Gather> {
        let Gather { blocks } = request;
        let mut times = Vec::new();
        charge.reserve(&mut times, blocks.len())?;
        self.clock()?.gather(&blocks, |time| times.push(time))?;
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
        let view = self.view();
        let names = view.names(kind, states, charge)?;
        drop(view);
        Ok(names)
    }

    fn declarations(&self, request: Declared, charge: &mut Charge) -> Answer<Declared> {
        let Declared { kind, pallet, member, through } = request;
        let view = self.view();
        let rows = view.declarations(kind, &pallet, &member, through, charge)?;
        drop(view);
        Ok(rows)
    }

    fn declaration_runs(&self, request: Runs, charge: &mut Charge) -> Answer<Runs> {
        let Runs { kind, pallet, member, blocks } = request;
        if kind == Kind::Extension {
            crate::probe::count(crate::probe::Site::BodyRead { store: &self.store }, 1);
        }
        let view = self.view();
        let rows = view.declaration_runs(kind, &pallet, &member, &blocks, charge)?;
        drop(view);
        Ok(rows)
    }

    fn timeline(&self, request: Timeline, charge: &mut Charge) -> Answer<Timeline> {
        let Timeline { kind, pallet, member, blocks } = request;
        let view = self.view();
        let rows = view.timeline(kind, &pallet, &member, &blocks, charge)?;
        drop(view);
        Ok(rows)
    }

    fn runtime_runs(&self, request: Runtimes, charge: &mut Charge) -> Answer<Runtimes> {
        let Runtimes { blocks } = request;
        let view = self.view();
        let runs = view.runtime_runs(&blocks, charge)?;
        drop(view);
        Ok(runs)
    }

    fn post_state_runtime(&self, request: PostState, charge: &mut Charge) -> Answer<PostState> {
        let PostState { block } = request;
        let view = self.view();
        let run = view.post_state_runtime(block, charge)?;
        drop(view);
        Ok(run)
    }

    fn selection(&self, request: Selection, _charge: &Charge) -> Answer<Selection> {
        let Selection { block } = request;
        let view = self.view();
        let selected = view.selection(block)?;
        drop(view);
        Ok(selected)
    }

    fn storage_at(&self, request: Storage, charge: &mut Charge) -> Answer<Storage> {
        let Storage { name, block } = request;
        let view = self.view();
        let resolved = view.storage_at(&name, block, charge)?;
        drop(view);
        Ok(resolved)
    }

    fn outers_at(&self, request: Outers, charge: &mut Charge) -> Answer<Outers> {
        let Outers { state, needed } = request;
        let view = self.view();
        let (states, loaded) = view.outers(state, needed, charge)?;
        drop(view);
        let count = loaded.iter().flatten().count();
        if count > 0 {
            crate::probe::count(crate::probe::Site::OuterRead { store: &self.store }, count);
        }
        Ok((states, loaded))
    }

    fn errors_at(&self, request: Errors, charge: &mut Charge) -> Answer<Errors> {
        let Errors { state } = request;
        let view = self.view();
        let errors = view.errors_at(state, charge)?;
        drop(view);
        Ok(errors)
    }

    fn executed_codes(&self, request: Executed, charge: &mut Charge) -> Answer<Executed> {
        let Executed { states, blocks } = request;
        let view = self.view();
        let source = view.code_history(
            &self.head,
            states,
            sp_core::traits::CallContext::Offchain,
            Some(&self.budget),
        )?;
        let executed = declared::executed_codes(&view, &source, &blocks, charge)?;
        drop(source);
        drop(view);
        Ok(executed)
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
        drop(view);
        Ok(rows)
    }

    fn require_point(&self, request: Point, _charge: &Charge) -> Answer<Point> {
        let Point { entry, block } = request;
        let view = self.view();
        let start = view.require_point(&self.head, &entry, block)?.capture_start();
        drop(view);
        Ok(start)
    }

    fn point_pairs(&self, request: Pairs, charge: &mut Charge) -> Answer<Pairs> {
        let Pairs { entry, pairs, provenance } = request;
        let mut refs = Vec::new();
        charge.reserve(&mut refs, pairs.len())?;
        refs.extend(pairs.iter().map(|(key, block)| (key.as_deref(), *block)));
        let view = self.view();
        let result = view.point_pairs(&self.head, &entry, &refs, provenance, charge)?;
        drop(view);
        Ok(result)
    }

    fn key_write_ranges(&self, request: Writes, charge: &mut Charge) -> Answer<Writes> {
        let Writes { entry, key, blocks } = request;
        let view = self.view();
        let ranges = view.key_write_ranges(&self.head, &entry, &key, &blocks, charge)?;
        drop(view);
        Ok(ranges)
    }

    fn bodies(&mut self, request: BlockBodies, charge: &mut Charge) -> Answer<BlockBodies> {
        let BlockBodies { id, blocks } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, &inputs, Some(&self.budget))?;
        let source = capture.blocks();
        let result = scan::bodies(&source, blocks, charge)?;
        drop(source);
        drop(capture);
        drop(view);
        Ok(result)
    }

    fn indexed_from(&self, request: Indexed, _charge: &Charge) -> Answer<Indexed> {
        let Indexed { entry, occurrence, first } = request;
        let view = self.view();
        let found = import::indexed_from(&view, &self.head, &entry, occurrence, first)?;
        drop(view);
        Ok(found)
    }

    fn index_span(&self, request: IndexSpan, _charge: &Charge) -> Answer<IndexSpan> {
        let IndexSpan { entry, occurrence, block } = request;
        let view = self.view();
        let span = view.index_span(&entry, occurrence, block)?;
        drop(view);
        Ok(span)
    }

    fn kept_extent(&self, request: Extent, _charge: &Charge) -> Answer<Extent> {
        let Extent { entry, blocks, direction } = request;
        let view = self.view();
        let (span, error) = view.kept_extent(&self.head, &entry, blocks, direction)?;
        drop(view);
        Ok((span, error.map(Failure::from)))
    }

    fn lookup_encoding_run(
        &self,
        request: EncodingRun,
        charge: &mut Charge,
    ) -> Answer<EncodingRun> {
        let EncodingRun { entry, occurrence, block } = request;
        let view = self.view();
        let run = view.lookup_encoding_run(&self.head, &entry, occurrence, block, charge)?;
        drop(view);
        Ok(run)
    }

    fn handle(&mut self) -> Result<Handle, Failure> {
        let id = Handle(self.next);
        self.next = self.next.checked_add(1).ok_or(Failure::InvalidHandle)?;
        Ok(id)
    }

    fn keep<T>(&mut self, value: T, wrap: fn(Box<T>) -> Capture) -> Result<Handle, Failure> {
        let id = self.handle()?;
        let entry = shukuzo_store::availability::tree_bytes::<(Handle, Capture, Charge)>(1)?;
        let charge = self.budget.charge(size_of::<T>() + entry)?;
        let _ = self.captures.insert(id, (wrap(Box::new(value)), charge));
        Ok(id)
    }

    fn get(&mut self, id: Handle) -> Result<&mut Capture, Failure> {
        let (capture, _) = self.captures.get_mut(&id).ok_or(Failure::InvalidHandle)?;
        Ok(capture)
    }

    fn history_inputs(&mut self, id: Handle) -> Result<Vec<Requested>, Failure> {
        let Capture::History(inputs) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        Ok(inputs.clone())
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
        drop(view);
        let retained = self.budget.charge(0)?;
        self.keep(
            DefinitionsCursor { kind, through, after: None, done: false, retained },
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
        let Capture::Definitions(cursor) = self.get(id)? else {
            return Err(Failure::InvalidHandle);
        };
        if cursor.done {
            drop(view);
            return Ok(Batch(Vec::new()));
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
        drop(reader);
        drop(view);
        Ok(Batch(rows))
    }

    fn layouts(&mut self, request: Layouts, charge: &mut Charge) -> Answer<Layouts> {
        let Layouts { id, values } = request;
        let view = self.view();
        let Capture::Definitions(cursor) = self.get(id)? else {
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
        drop(reader);
        drop(view);
        Ok(rows)
    }

    fn as_of_rows(&mut self, request: AsOf, charge: &mut Charge) -> Answer<AsOf> {
        let AsOf { entry, block, prefix, rows, provenance } = request;
        let mut retained = self.budget.charge(0)?;
        retained.grow(2 * (entry.encoded_size() + prefix.len()))?;
        let view = self.view();
        let validated = view.as_of_rows(
            &self.head,
            entry.clone(),
            block,
            prefix.clone(),
            None,
            scan::size(rows).get(),
            crate::table::BATCH_BYTES,
            provenance,
            charge.split(0),
        )?;
        drop(validated);
        drop(view);
        self.keep(
            PointCursor {
                entry,
                block,
                prefix,
                rows,
                provenance,
                after: None,
                done: false,
                retained,
            },
            Capture::Rows,
        )
    }

    fn next_point(&mut self, request: NextPoint, charge: &mut Charge) -> Answer<NextPoint> {
        let NextPoint { id } = request;
        let view = self.view();
        let head = self.head.clone();
        let Capture::Rows(point) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        if point.done {
            drop(view);
            return Ok(None);
        }
        let mut cursor = view.as_of_rows(
            &head,
            point.entry.clone(),
            point.block,
            point.prefix.clone(),
            point.after.as_deref(),
            scan::size(point.rows).get(),
            crate::table::BATCH_BYTES,
            point.provenance,
            charge.split(0),
        )?;
        let next = cursor.next_admitted();
        drop(cursor);
        drop(view);
        let Some((batch, reads)) = next else {
            point.done = true;
            return Ok(None);
        };
        let (rows, batch_charge) = batch?.into_parts();
        charge.absorb(batch_charge);
        if let Some(last) = rows.last() {
            let key = Vec::from(last.key());
            point
                .retained
                .resize(2 * (point.entry.encoded_size() + point.prefix.len()) + key.capacity())?;
            point.after = Some(key);
        } else {
            point.done = true;
        }
        Ok(Some((rows, reads)))
    }

    fn history(&mut self, request: StartHistory, _charge: &Charge) -> Answer<StartHistory> {
        let StartHistory { inputs } = request;
        let view = self.view();
        let validated = view.history(&self.head, &inputs, Some(&self.budget))?;
        drop(validated);
        drop(view);
        let id = self.handle()?;
        let entry = shukuzo_store::availability::tree_bytes::<(Handle, Capture, Charge)>(1)?;
        let charge = self.budget.charge(inputs.encoded_size() + entry)?;
        let _ = self.captures.insert(id, (Capture::History(inputs), charge));
        Ok(id)
    }

    fn kept(&mut self, request: Kept, charge: &mut Charge) -> Answer<Kept> {
        let Kept { id, entry, blocks } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, &inputs, Some(&self.budget))?;
        let mut ranges = Vec::new();
        let mut allocation: Result<(), Failure> = Ok(());
        capture.visit_kept(&entry, blocks, |range| {
            if allocation.is_ok() {
                match charge.reserve(&mut ranges, 1) {
                    Ok(()) => ranges.push(range),
                    Err(error) => allocation = Err(Failure::from(error)),
                }
            }
        })?;
        drop(capture);
        drop(view);
        allocation?;
        Ok(Batch(ranges))
    }

    fn require(&mut self, request: Require, _charge: &Charge) -> Answer<Require> {
        let Require { id, entries, blocks } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, &inputs, Some(&self.budget))?;
        let result = capture.require(&entries, blocks, None);
        drop(capture);
        drop(view);
        Ok(result?)
    }

    fn scan(&mut self, request: StartScan, _charge: &Charge) -> Answer<StartScan> {
        let StartScan { id, storage, blocks, direction, prefix } = request;
        let inputs = self.history_inputs(id)?;
        let mut owner = self.budget.charge(0)?;
        owner.grow(storage.encoded_size() + prefix.encoded_size() + inputs.encoded_size())?;
        let view = self.view();
        let capture = view.history(&self.head, &inputs, Some(&self.budget))?;
        let mut cursor = capture.scan(&file::Kind::Storage(storage.clone()), blocks.clone())?;
        cursor.select_reverse(direction)?;
        if let Some(prefix) = &prefix {
            cursor.restrict_prefix(prefix.clone())?;
        }
        drop(cursor);
        drop(capture);
        drop(view);
        self.keep(Scan::new(inputs, storage, blocks, direction, prefix, owner), Capture::Scan)
    }

    fn visit(&mut self, request: Visit, charge: &mut Charge) -> Answer<Visit> {
        let Visit { id, rows } = request;
        let view = self.view();
        let head = self.head.clone();
        let budget = Arc::clone(&self.budget);
        let Capture::Scan(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let result = capture.visit(&view, &head, &budget, rows, charge)?;
        drop(view);
        Ok(result)
    }

    fn count_storage(&mut self, request: Count, charge: &mut Charge) -> Answer<Count> {
        let Count { id, rows } = request;
        let view = self.view();
        let head = self.head.clone();
        let budget = Arc::clone(&self.budget);
        let Capture::Scan(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let result = capture.count(&view, &head, &budget, rows, charge)?;
        drop(view);
        Ok(result)
    }

    fn headers(&mut self, request: BlockHeaders, charge: &mut Charge) -> Answer<BlockHeaders> {
        let BlockHeaders { id, ranges, direction } = request;
        let inputs = self.history_inputs(id)?;
        let view = self.view();
        let capture = view.history(&self.head, &inputs, Some(&self.budget))?;
        let blocks = capture.blocks();
        let result = scan::headers(&blocks, ranges, direction, charge)?;
        drop(blocks);
        drop(capture);
        drop(view);
        Ok(result)
    }

    fn prepare_lookup(
        &mut self,
        request: PrepareLookup,
        _charge: &Charge,
    ) -> Answer<PrepareLookup> {
        let PrepareLookup { entry, occurrence, blocks, direction } = request;
        let view = self.view();
        let (index, refusal) = view.prepare_lookup(
            &self.head,
            entry.clone(),
            occurrence,
            blocks,
            direction,
            &self.budget,
        )?;
        let span = index.blocks();
        drop(index);
        drop(view);
        Ok(Lookup {
            id: self.keep(
                Postings::new(entry, occurrence, span.clone(), direction),
                Capture::Postings,
            )?,
            blocks: span,
            refusal: refusal.map(Failure::from),
        })
    }

    fn encoding(&mut self, request: Encoding, charge: &mut Charge) -> Answer<Encoding> {
        let Encoding { id, block } = request;
        let view = self.view();
        let head = self.head.clone();
        let budget = Arc::clone(&self.budget);
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let result = capture.declarations(&view, &head, &budget, block, charge)?;
        drop(view);
        Ok(result)
    }

    fn source_names(&mut self, request: Sources, charge: &mut Charge) -> Answer<Sources> {
        let Sources { id, block } = request;
        let view = self.view();
        let head = self.head.clone();
        let budget = Arc::clone(&self.budget);
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let result = capture.source_names(&view, &head, &budget, block, charge)?;
        drop(view);
        Ok(result)
    }

    fn seek(&mut self, request: Seek, _charge: &Charge) -> Answer<Seek> {
        let Seek { id, prefix, direction } = request;
        let budget = Arc::clone(&self.budget);
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        capture.seek(prefix, direction, &budget)
    }

    fn postings(&mut self, request: NextPostings, charge: &mut Charge) -> Answer<NextPostings> {
        let NextPostings { id, rows } = request;
        let view = self.view();
        let head = self.head.clone();
        let budget = Arc::clone(&self.budget);
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let result = capture.next(&view, &head, &budget, rows, charge)?;
        drop(view);
        Ok(result)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "the generated dispatch moves each decoded request into its handler"
    )]
    fn state_open(&mut self, request: StateOpen, charge: &mut Charge) -> Answer<StateOpen> {
        state::open(self, &request, charge)
    }

    fn state_get(&self, request: StateGet, charge: &mut Charge) -> Answer<StateGet> {
        state::get(self, request, charge)
    }

    fn state_page(&self, request: StatePage, charge: &mut Charge) -> Answer<StatePage> {
        state::page(self, request, charge)
    }

    fn state_node(&self, request: StateNode, charge: &mut Charge) -> Answer<StateNode> {
        state::node(self, request, charge)
    }

    fn release(&mut self, request: Release, _charge: &Charge) -> Answer<Release> {
        let Release { id } = request;
        self.captures.remove(&id).map(|_| ()).ok_or(Failure::InvalidHandle)
    }
}
