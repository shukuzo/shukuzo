//! One statement, one socket. The node owns the publication and all cursors derived from it.

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use datafusion::common::DataFusionError;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, Decode, Encode, EncodeLike, Output};
use parking_lot::Mutex;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{self, Kind};
use shukuzo_store::file::{self, Row};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::runtime::RecordedVersion;
use shukuzo_store::{BlockTrie, Clock, ReadView, Store, StoreError};
use sp_core::H256;
use sp_runtime::generic::BlockId;
use tonic::{Code, Status};

pub use crate::tables::HeadCode;

mod remote;
pub mod scan;
mod sink;
mod state;
pub use remote::{Calls, Cursor, Remote};
pub use state::{Forms, Opened, ReadGate};

#[cfg(test)]
pub(crate) mod tests;
mod wire;

use scan::{Batch, Postings, Progress, Scan, Version};
use sink::{Sink, Stream, Streamed};
use wire::{Frames, Incoming, Wire};

/// One frame, including the length and continuation flags.
pub const FRAME_BYTES: usize = import::PASS_BYTES;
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
pub use tags::{Failure, QueryPayload, Task, Terminal};

/// A reader's handle, local to one statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub struct Handle(u32);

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

/// One Flight message or final answer delivered from a worker back to the node.
pub enum Delivered {
    /// One encoded Arrow IPC message, holding its charge in `CALL_BYTES` until the next poll.
    FlightData {
        /// Encoded Arrow Flight payload.
        data: Box<arrow_flight::FlightData>,
        /// Call-memory charge held until the stream is polled for the next message or dropped.
        charge: Charge,
    },
    /// Terminal message ending the call cleanly or with a worker-side refusal.
    End(Terminal),
}

impl core::fmt::Debug for Delivered {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::FlightData { data: _, charge: _ } => f.write_str("Delivered::FlightData(..)"),
            Self::End(terminal) => f.debug_tuple("Delivered::End").field(terminal).finish(),
        }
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
        Ok(wire.answer::<Option<Open>>()?.map(|open| Self { open, wire: Mutex::new(wire) }))
    }

    /// Reads the zygote declaration initialization, plus any pre-compiled head form fd.
    pub(crate) fn connect_declaration(socket: UnixStream) -> Result<DeclarationInit, Failure> {
        let mut wire = Wire::new(socket);
        let init: Init = wire.answer()?;
        let head_form = match init.head_form_hash {
            Some(hash) => Some((hash, wire.receive_fd()?)),
            None => None,
        };
        let client = init.open.map(|open| Self { open, wire: Mutex::new(wire) });
        Ok(DeclarationInit { ss58_format: init.ss58_format, client, head_form })
    }

    /// Reads the statement assignment for one forked worker call.
    pub(crate) fn connect_work(socket: UnixStream) -> Result<(Self, Task), Failure> {
        let mut wire = Wire::new(socket);
        let work: Work = wire.answer()?;
        Ok((Self { open: work.open, wire: Mutex::new(wire) }, work.task))
    }

    /// The immutable facts received at the start of the call.
    pub const fn open(&self) -> &Open {
        &self.open
    }

    /// Sends one encoded `FlightData` message to the node.
    pub(crate) fn send_flight_data(&self, data: &arrow_flight::FlightData) -> Result<(), Failure> {
        self.wire.lock().send_flight_data(data)
    }

    /// Sends the final answer frame of a statement call to the node.
    pub(crate) fn send_terminal(&self, terminal: &Terminal) -> Result<(), Failure> {
        self.wire.lock().send_terminal(terminal)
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

enum Capture {
    History(Box<import::History>),
    Rows(Box<import::Rows<Row>>),
    Definitions(Box<declared::Definitions>),
    Scan(Box<Scan>),
    Postings(Box<Postings>),
}

struct Node<Dest> {
    output: Arc<Mutex<Dest>>,
    pass: Arc<state::Pass>,
    clock: Result<Clock, Failure>,
    view: ReadView,
    head: Finalized,
    forms: Arc<Forms>,
    reads: ReadGate,
    state: Option<(Handle, Box<BlockTrie>, Charge)>,
    budget: Arc<Budget>,
    next: u32,
    captures: BTreeMap<Handle, (Capture, Charge)>,
}

/// The node computes a head's facts once. Only its encoded opening message crosses the socket.
#[derive(Clone)]
pub struct Publication {
    view: ReadView,
    head: Finalized,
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
    /// Captures one finalized head and the catalogue revision it belongs to.
    pub fn capture(
        view: ReadView,
        requested: Option<&BlockId<Block>>,
        forms: Arc<Forms>,
        reads: ReadGate,
    ) -> Result<Option<Self>, Failure> {
        let Some(at) = view.finalized(requested)? else { return Ok(None) };
        let chain = view.store().chain();
        let head = at.header();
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
            latest: view.head().ok_or(StoreError::MissingHead)?,
            revision: view.revision(),
            declaration_key: view.declaration_key(head.number)?,
            lowest: view.lowest_number(),
            first: view.first_history_point().map_err(Failure::from),
            starting_state: view.starting_state().map_err(Failure::from),
            clock: view.clock().map(|clock| clock.blocks()).map_err(Failure::from),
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
        Ok(Some(Self { view, head: at, open: Arc::new(open), forms, reads }))
    }

    /// Hash of the pinned finalized head block.
    pub fn head_hash(&self) -> H256 {
        self.head.hash()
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
            drop(frames.reply(&Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    let Some(publication) = publication else {
        return frames.reply(&Ok(InitRef { ss58_format, open: None, head_form_hash: None }));
    };
    let head_form = match &publication.open.code {
        Ok(Some(code)) => match wait_worker_form(store, &code.hash, &socket) {
            Ok(file) => Some((code.hash, file)),
            Err(failure) => {
                drop(frames.reply(&Err::<(), _>(failure.clone())));
                return Err(failure);
            }
        },
        Ok(None) | Err(_) => None,
    };
    let reader = Arc::clone(&socket);
    let budget = frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(&socket));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let output = Arc::new(Mutex::new(frames));
    let mut node = match Node::try_new(publication, budget, Arc::clone(&output), pass) {
        Ok(node) => node,
        Err(error) => {
            drop(output.lock().reply(&Err::<(), _>(error.clone())));
            return Err(error);
        }
    };
    {
        let mut locked = output.lock();
        locked.reply(&Ok(InitRef {
            ss58_format,
            open: Some(open.as_ref()),
            head_form_hash: head_form.as_ref().map(|(hash, _)| *hash),
        }))?;
        if let Some((_, file)) = &head_form {
            locked.send_fd(file)?;
        }
    }
    drop(head_form);
    // Bound: one declaration request per iteration until the zygote closes its socket.
    loop {
        let mut charge = node.budget.charge(0)?;
        let request = match wire::request::<Request>(&reader, &mut charge) {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(Failure::Limit) => return node.output.lock().reply(&Err::<(), _>(Failure::Limit)),
            Err(error) => return Err(error),
        };
        request.dispatch(&mut node, &mut charge)?;
    }
}

/// Serves one worker call: sends `task`, answers store requests, and forwards Flight answers.
///
/// Waits on `ready` before charging and reading each `FlightData` frame so at most one result
/// message is charged in `CALL_BYTES` at a time.
pub fn serve_call<S: Send + Sync + 'static>(
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    publication: Publication,
    task: &Task,
    deliver: &tokio::sync::mpsc::Sender<Delivered>,
    ready: &std::sync::mpsc::Receiver<()>,
) -> Result<(), Failure> {
    let frames = Frames::new(Arc::clone(&socket), stream);
    let reader = Arc::clone(&socket);
    let budget =
        frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(stream(&socket)));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let output = Arc::new(Mutex::new(frames));
    let mut node = match Node::try_new(publication, budget, Arc::clone(&output), pass) {
        Ok(node) => node,
        Err(error) => {
            send_failure(deliver, error);
            return Ok(());
        }
    };
    output.lock().reply(&Ok(WorkRef { open: open.as_ref(), task }))?;
    // Bound: one store request or answer frame per iteration until EOF, terminal frame, or cancel.
    loop {
        let mut charge = match node.budget.charge(0) {
            Ok(charge) => charge,
            Err(error) => {
                send_failure(deliver, Failure::from(error));
                return Ok(());
            }
        };
        match wire::next_incoming::<Request>(stream(&reader), &node.budget, &mut charge, ready) {
            Ok(None) | Err(Failure::Closed) => return Ok(()),
            Ok(Some(Incoming::Request(request))) => {
                if !dispatch_call_request(request, &mut node, &mut charge, deliver) {
                    return Ok(());
                }
            }
            Ok(Some(Incoming::FlightData { data, charge: msg_charge })) => {
                if deliver
                    .blocking_send(Delivered::FlightData { data, charge: msg_charge })
                    .is_err()
                {
                    return Ok(());
                }
            }
            Ok(Some(Incoming::End(terminal))) => {
                drop(deliver.blocking_send(Delivered::End(terminal)));
                return Ok(());
            }
            Err(error) => {
                if matches!(error, Failure::Limit) {
                    drop(node.output.lock().reply(&Err::<(), _>(Failure::Limit)));
                }
                send_failure(deliver, error);
                return Ok(());
            }
        }
    }
}

fn dispatch_call_request<S: Send + Sync + 'static>(
    request: Request,
    node: &mut Node<Frames<S>>,
    charge: &mut Charge,
    deliver: &tokio::sync::mpsc::Sender<Delivered>,
) -> bool {
    let Err(error) = request.dispatch(node, charge) else { return true };
    if !matches!(error, Failure::Closed) {
        send_failure(deliver, error);
    }
    false
}

fn send_failure(deliver: &tokio::sync::mpsc::Sender<Delivered>, error: Failure) {
    let status = Status::from(crate::error::wording(&error.into_error()));
    drop(deliver.blocking_send(Delivered::End(Terminal::Refusal {
        code: i32::from(status.code()),
        message: String::from(status.message()),
    })));
}

/// Serves one call. Returning releases its view, cursors, leases and state together.
pub fn serve<S: Send + Sync + 'static>(
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    publication: Option<Publication>,
) -> Result<(), Failure> {
    let mut frames = Frames::new(Arc::clone(&socket), stream);
    let Some(publication) = publication else { return frames.reply(&Ok(None::<Open>)) };
    let reader = Arc::clone(&socket);
    let budget =
        frames.budget(Budget::try_new(CALL_BYTES)?, move || import::waiting(stream(&socket)));
    let open = Arc::clone(&publication.open);
    let pass = frames.pass();
    let output = Arc::new(Mutex::new(frames));
    let mut node = match Node::try_new(publication, budget, Arc::clone(&output), pass) {
        Ok(node) => node,
        Err(error) => return output.lock().reply(&Err::<(), _>(error)),
    };
    output.lock().reply(&Ok(Some(open.as_ref())))?;
    // Bound: one request per iteration, until the worker closes its socket.
    loop {
        let mut charge = node.budget.charge(0)?;
        let request = match wire::request::<Request>(stream(&reader), &mut charge) {
            Ok(Some(request)) => request,
            Ok(None) => return Ok(()),
            Err(Failure::Limit) => return node.output.lock().reply(&Err::<(), _>(Failure::Limit)),
            Err(error) => return Err(error),
        };
        request.dispatch(&mut node, &mut charge)?;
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

impl EncodeLike<NameRun<String, declared::Unread>> for NameRun<&str, &declared::Unread> {}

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
    (@call StateOpen $client:ident, $args:ident) => { $client.wire.lock().open($args) };
    (@call $other:ident $client:ident, $args:ident) => { $client.wire.lock().call(&Request::$other($args)) };
    (@reply StateOpen $node:ident, $reply:ident) => { $node.output.lock().open(&$reply) };
    (@reply $other:ident $node:ident, $reply:ident) => { $node.output.lock().reply(&$reply) };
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
        }
        use requests::Request;
        impl Client {
            $(#[doc = concat!("Reads `", stringify!($name), "` from this statement's publication.")]
            pub fn $name(&self, $($arg: $ty),*) -> Result<$reply, Failure> {
                let args = $variant { $($arg),* };
                requests!(@call $variant self, args)
            })*
        }
        impl Request {
            fn dispatch<S: Send + Sync + 'static>(self, node: &mut Node<Frames<S>>, charge: &mut Charge) -> Result<(), Failure> {
                match self { $(Self::$variant(args) => {
                    node.output.lock().begin(&node.reads);
                    let reply = node.$name(args, charge);
                    requests!(@reply $variant node, reply)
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

impl<Dest: Output + Send + 'static> Node<Dest> {
    fn try_new(
        publication: Publication,
        mut budget: Budget,
        output: Arc<Mutex<Dest>>,
        pass: Arc<state::Pass>,
    ) -> Result<Self, Failure> {
        budget.spend(TRANSPORT_BYTES + size_of::<Self>())?;
        let budget = Arc::new(budget);
        let Publication { view, head, forms, reads, open: _ } = publication;
        let clock = match view.clock() {
            Ok(clock) => Ok(clock.reader(budget.charge(0)?)),
            Err(error) => Err(Failure::from(error)),
        };
        Ok(Self {
            output,
            pass,
            clock,
            view,
            head,
            forms,
            reads,
            state: None,
            budget,
            next: 0,
            captures: BTreeMap::new(),
        })
    }

    fn clock(&self) -> Result<&Clock, Failure> {
        self.clock.as_ref().map_err(Clone::clone)
    }

    fn batch<
        R: Reply<Value: Stream<Start = Compact<u32>, Tail = ()>>,
        V: EncodeLike<<R::Value as Stream>::Item>,
        T,
        Read: FnMut(T) -> Result<V, Failure>,
    >(
        &self,
        inputs: Vec<T>,
        charge: &Charge,
        mut read: Read,
    ) -> Streamed<R> {
        let output = &mut *self.output.lock();
        let mut sink = Sink::<R, _>::new(output);
        sink.start(&sink::count(inputs.len()));
        for (position, input) in inputs.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            sink.row(read(input)?);
        }
        Ok(sink.finish(&()))
    }

    fn numbers(&self, request: Numbers, charge: &Charge) -> Streamed<Numbers> {
        self.batch(request.hashes, charge, |hash| Ok(self.view.finalized_number(&hash)?))
    }

    fn finalized(&self, request: Headers, charge: &Charge) -> Streamed<Headers> {
        let output = &mut *self.output.lock();
        let mut sink = Sink::<Headers, _>::new(output);
        sink.start(&sink::count(request.blocks.len()));
        for (position, block) in request.blocks.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let at = self.view.finalized(Some(&BlockId::Number(block)))?;
            sink.row(at.as_ref().map(Finalized::header));
        }
        Ok(sink.finish(&()))
    }

    fn require_state_range(
        &mut self,
        request: RequireState,
        _charge: &Charge,
    ) -> Answer<RequireState> {
        let RequireState { blocks } = request;
        Ok(self.view.hold_state_range(&self.head, &blocks)?)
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

    fn gather(&self, request: Gather, _charge: &Charge) -> Streamed<Gather> {
        let output = &mut *self.output.lock();
        let Gather { blocks } = request;
        let mut sink = Sink::<Gather, _>::new(output);
        sink.start(&sink::count(blocks.len()));
        self.clock()?.gather(&blocks, |time| sink.row(time))?;
        Ok(sink.finish(&()))
    }

    fn resolve(&self, request: Resolve, charge: &Charge) -> Streamed<Resolve> {
        let clock = self.clock()?;
        self.batch(request.instants, charge, |(time, written)| {
            Ok(crate::block::time::resolve(clock, self.head.header().number, time, &written)?)
        })
    }

    fn first_time(&self, request: First, _charge: &Charge) -> Answer<First> {
        let First { blocks, at_least_ms } = request;
        Ok(self.clock()?.first(blocks, |ms| i128::from(ms) >= at_least_ms)?)
    }

    fn declared_names(&self, request: DeclaredNames, charge: &mut Charge) -> Answer<DeclaredNames> {
        let DeclaredNames { kind, states } = request;
        Ok(self.view.names(kind, states, charge)?)
    }

    fn declarations(&self, request: Declared, charge: &mut Charge) -> Answer<Declared> {
        let Declared { kind, pallet, member, through } = request;
        Ok(self.view.declarations(kind, &pallet, &member, through, charge)?)
    }

    fn declaration_runs(&self, request: Runs, charge: &mut Charge) -> Answer<Runs> {
        let Runs { kind, pallet, member, blocks } = request;
        if kind == Kind::Extension {
            crate::probe::count(crate::probe::Site::BodyRead { store: self.view.store() }, 1);
        }
        Ok(self.view.declaration_runs(kind, &pallet, &member, &blocks, charge)?)
    }

    fn timeline(&self, request: Timeline, charge: &mut Charge) -> Answer<Timeline> {
        let Timeline { kind, pallet, member, blocks } = request;
        Ok(self.view.timeline(kind, &pallet, &member, &blocks, charge)?)
    }

    fn runtime_runs(&self, request: Runtimes, charge: &mut Charge) -> Answer<Runtimes> {
        let Runtimes { blocks } = request;
        Ok(self.view.runtime_runs(&blocks, charge)?)
    }

    fn post_state_runtime(&self, request: PostState, charge: &mut Charge) -> Answer<PostState> {
        let PostState { block } = request;
        Ok(self.view.post_state_runtime(block, charge)?)
    }

    fn selection(&self, request: Selection, _charge: &Charge) -> Answer<Selection> {
        let Selection { block } = request;
        Ok(self.view.selection(block)?)
    }

    fn storage_at(&self, request: Storage, charge: &mut Charge) -> Answer<Storage> {
        let Storage { name, block } = request;
        Ok(self.view.storage_at(&name, block, charge)?)
    }

    fn outers_at(&self, request: Outers, charge: &mut Charge) -> Answer<Outers> {
        let Outers { state, needed } = request;
        let (states, loaded) = self.view.outers(state, needed, charge)?;
        let count = loaded.iter().flatten().count();
        if count > 0 {
            crate::probe::count(crate::probe::Site::OuterRead { store: self.view.store() }, count);
        }
        Ok((states, loaded))
    }

    fn errors_at(&self, request: Errors, charge: &mut Charge) -> Answer<Errors> {
        let Errors { state } = request;
        Ok(self.view.errors_at(state, charge)?)
    }

    fn executed_codes(&self, request: Executed, charge: &mut Charge) -> Answer<Executed> {
        let Executed { states, blocks } = request;
        let source = self.view.code_history(
            &self.head,
            states,
            sp_core::traits::CallContext::Offchain,
            Some(&self.budget),
        )?;
        Ok(declared::executed_codes(&self.view, &source, &blocks, charge)?)
    }

    fn records(&self, request: RecordBatch, charge: &mut Charge) -> Streamed<RecordBatch> {
        let RecordBatch { hashes, metadata } = request;
        let output = &mut *self.output.lock();
        let mut sink = Sink::<RecordBatch, _>::new(output);
        sink.start(&sink::count(hashes.len()));
        for (position, hash) in hashes.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let mut held = charge.split(0);
            let (version, bytes) = shukuzo_store::runtime::record(
                &self.view,
                &hash,
                if metadata { Some(&mut held) } else { None },
            )?;
            sink.row((RecordedVersion(version), bytes));
        }
        Ok(sink.finish(&()))
    }

    fn require_point(&self, request: Point, _charge: &Charge) -> Answer<Point> {
        let Point { entry, block } = request;
        Ok(self.view.require_point(&self.head, &entry, block)?.capture_start())
    }

    fn point_pairs(&self, request: Pairs, charge: &mut Charge) -> Answer<Pairs> {
        let Pairs { entry, pairs, provenance } = request;
        let mut refs = Vec::new();
        charge.reserve(&mut refs, pairs.len())?;
        refs.extend(pairs.iter().map(|(key, block)| (key.as_deref(), *block)));
        Ok(self.view.point_pairs(&self.head, &entry, &refs, provenance, charge)?)
    }

    fn key_write_ranges(&self, request: Writes, charge: &mut Charge) -> Answer<Writes> {
        let Writes { entry, key, blocks } = request;
        Ok(self.view.key_write_ranges(&self.head, &entry, &key, &blocks, charge)?)
    }

    fn bodies(&mut self, request: BlockBodies, charge: &mut Charge) -> Streamed<BlockBodies> {
        let BlockBodies { id, blocks } = request;
        let Capture::History(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let source = capture.blocks();
        scan::bodies(&source, blocks, charge, &mut *self.output.lock())
    }

    fn indexed_from(&self, request: Indexed, _charge: &Charge) -> Answer<Indexed> {
        let Indexed { entry, occurrence, first } = request;
        Ok(import::indexed_from(&self.view, &self.head, &entry, occurrence, first)?)
    }

    fn index_span(&self, request: IndexSpan, _charge: &Charge) -> Answer<IndexSpan> {
        let IndexSpan { entry, occurrence, block } = request;
        Ok(self.view.index_span(&entry, occurrence, block)?)
    }

    fn kept_extent(&self, request: Extent, _charge: &Charge) -> Answer<Extent> {
        let Extent { entry, blocks, direction } = request;
        let (span, error) = self.view.kept_extent(&self.head, &entry, blocks, direction)?;
        Ok((span, error.map(Failure::from)))
    }

    fn lookup_encoding_run(
        &self,
        request: EncodingRun,
        charge: &mut Charge,
    ) -> Answer<EncodingRun> {
        let EncodingRun { entry, occurrence, block } = request;
        Ok(self.view.lookup_encoding_run(&self.head, &entry, occurrence, block, charge)?)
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

    fn definitions(
        &mut self,
        request: StartDefinitions,
        _charge: &Charge,
    ) -> Answer<StartDefinitions> {
        let StartDefinitions { kind, through } = request;
        self.keep(declared::Definitions::try_new(&self.view, kind, through)?, Capture::Definitions)
    }

    fn next_definitions(
        &mut self,
        request: NextDefinitions,
        charge: &mut Charge,
    ) -> Streamed<NextDefinitions> {
        let NextDefinitions { id, limit } = request;
        let output = Arc::clone(&self.output);
        let Capture::Definitions(rows) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let output = &mut *output.lock();
        let mut sink = Sink::<NextDefinitions, _>::new(output);
        for _ in 0..limit.get() {
            let mut held = charge.split(0);
            let Some(run) = rows.next_run(&mut held)? else { break };
            let (pallet, member) = run.name();
            let value = match run.reason() {
                Some(reason) => Err(reason),
                None => Ok(run.definition(&mut held)?),
            };
            sink.row(NameRun { pallet, member, states: run.states().clone(), value });
        }
        Ok(sink.finish(&()))
    }

    fn layouts(&mut self, request: Layouts, charge: &mut Charge) -> Streamed<Layouts> {
        let Layouts { id, values } = request;
        let output = Arc::clone(&self.output);
        let Capture::Definitions(rows) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let output = &mut *output.lock();
        let mut sink = Sink::<Layouts, _>::new(output);
        sink.start(&sink::count(values.len()));
        for (position, LayoutRequest { needed, states, usage }) in values.into_iter().enumerate() {
            import::check_batch(charge, position)?;
            let mut held = charge.split(0);
            sink.row(&rows.layout(needed, &states, usage, &mut held)?);
        }
        Ok(sink.finish(&()))
    }

    fn as_of_rows(&mut self, request: AsOf, charge: &mut Charge) -> Answer<AsOf> {
        let AsOf { entry, block, prefix, rows, provenance } = request;
        let mut owner = charge.split(0);
        owner.grow(2 * (entry.encoded_size() + prefix.len()))?;
        let cursor = self.view.as_of_rows(
            &self.head,
            entry,
            block,
            prefix,
            scan::size(rows).get(),
            crate::table::BATCH_BYTES,
            provenance,
            owner,
        )?;
        self.keep(cursor, Capture::Rows)
    }

    fn next_point(&mut self, request: NextPoint, _charge: &Charge) -> Answer<NextPoint> {
        let NextPoint { id } = request;
        let Capture::Rows(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let Some((rows, reads)) = capture.next() else { return Ok(None) };
        Ok(Some((rows?, reads)))
    }

    fn history(&mut self, request: StartHistory, _charge: &Charge) -> Answer<StartHistory> {
        let StartHistory { inputs } = request;
        self.keep(self.view.history(&self.head, &inputs, Some(&self.budget))?, Capture::History)
    }

    fn kept(&mut self, request: Kept, _charge: &Charge) -> Streamed<Kept> {
        let output = Arc::clone(&self.output);
        let Kept { id, entry, blocks } = request;
        let Capture::History(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let output = &mut *output.lock();
        let mut sink = Sink::<Kept, _>::new(output);
        capture.visit_kept(&entry, blocks, |range| sink.row(&range))?;
        Ok(sink.finish(&()))
    }

    fn require(&mut self, request: Require, _charge: &Charge) -> Answer<Require> {
        let Require { id, entries, blocks } = request;
        let Capture::History(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        Ok(capture.require(&entries, blocks, None)?)
    }

    fn scan(&mut self, request: StartScan, charge: &mut Charge) -> Answer<StartScan> {
        let StartScan { id, storage, blocks, direction, prefix } = request;
        let Capture::History(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        let mut owner = charge.split(0);
        owner.grow(storage.encoded_size() + prefix.encoded_size())?;
        let mut cursor = capture.scan(&file::Kind::Storage(storage), blocks)?;
        cursor.select_reverse(direction)?;
        if let Some(prefix) = prefix {
            cursor.restrict_prefix(prefix)?;
        }
        self.keep(Scan::new(cursor, owner), Capture::Scan)
    }

    fn visit(&mut self, request: Visit, charge: &mut Charge) -> Streamed<Visit> {
        let output = Arc::clone(&self.output);
        let Visit { id, rows } = request;
        let Capture::Scan(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        capture.visit(rows, charge, &mut *output.lock())
    }

    fn count_storage(&mut self, request: Count, charge: &mut Charge) -> Streamed<Count> {
        let output = Arc::clone(&self.output);
        let Count { id, rows } = request;
        let Capture::Scan(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        capture.count(rows, charge, &mut *output.lock())
    }

    fn headers(&mut self, request: BlockHeaders, charge: &Charge) -> Streamed<BlockHeaders> {
        let output = Arc::clone(&self.output);
        let BlockHeaders { id, ranges, direction } = request;
        let Capture::History(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        scan::headers(&capture.blocks(), ranges, direction, charge, &mut *output.lock())
    }

    fn prepare_lookup(
        &mut self,
        request: PrepareLookup,
        _charge: &Charge,
    ) -> Answer<PrepareLookup> {
        let PrepareLookup { entry, occurrence, blocks, direction } = request;
        let (index, refusal) = self.view.prepare_lookup(
            &self.head,
            entry,
            occurrence,
            blocks,
            direction,
            &self.budget,
        )?;
        let span = index.blocks();
        Ok(Lookup {
            id: self.keep(Postings::new(index), Capture::Postings)?,
            blocks: span,
            refusal: refusal.map(Failure::from),
        })
    }

    fn encoding(&mut self, request: Encoding, charge: &mut Charge) -> Answer<Encoding> {
        let Encoding { id, block } = request;
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        Ok(capture.index().declarations(block, charge)?)
    }

    fn source_names(&mut self, request: Sources, charge: &mut Charge) -> Answer<Sources> {
        let Sources { id, block } = request;
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        Ok(capture.index().source_names(block, charge)?)
    }

    fn seek(&mut self, request: Seek, charge: &Charge) -> Answer<Seek> {
        let Seek { id, prefix, direction } = request;
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        capture.seek(&prefix, direction, charge)
    }

    fn postings(&mut self, request: NextPostings, charge: &Charge) -> Streamed<NextPostings> {
        let output = Arc::clone(&self.output);
        let NextPostings { id, rows } = request;
        let Capture::Postings(capture) = self.get(id)? else { return Err(Failure::InvalidHandle) };
        capture.next(rows, charge, &mut *output.lock())
    }

    fn release(&mut self, request: Release, _charge: &Charge) -> Answer<Release> {
        let Release { id } = request;
        self.captures.remove(&id).map(|_| ()).ok_or(Failure::InvalidHandle)
    }
}
