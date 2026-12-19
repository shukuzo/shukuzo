//! One statement, one socket. The node owns the publication and all cursors derived from it.

use core::num::NonZeroU32;
use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::os::unix::net::UnixStream;
use std::sync::Arc;

use datafusion::common::DataFusionError;
use parity_scale_codec::{Compact, Decode, Encode, EncodeLike, Output};
use parking_lot::Mutex;
use shukuzo_core::block::{Block, Header};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::availability::Provenance;
use shukuzo_store::code::declared::{self, Kind};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::runtime::RecordedVersion;
use shukuzo_store::{Clock, ReadView, StoreError, file};
use sp_core::H256;
use sp_runtime::generic::BlockId;
use tonic::{Code, Status};

use crate::call::{self, Executor, Function, Pin};
use crate::flight;
pub use crate::tables::HeadCode;

pub mod scan;
mod sink;
#[cfg(test)]
pub(crate) mod tests;
mod wire;

use scan::{Batch, Postings, Progress, Scan, Version};
use sink::{Sink, Stream, Streamed};
use wire::{Frames, Wire};

/// One frame, including the length and continuation flags.
pub const FRAME_BYTES: usize = 64 << 10;
/// Largest request, including its length.
pub const MAX_REQUEST_BYTES: usize = 4 << 20;
/// One call's node and kernel allowance, independent of every other call.
pub const CALL_BYTES: usize = 32 << 20;
/// Socket buffers, page tables and the forwarded Flight message remain outside the reader.
const TRANSPORT_BYTES: usize = (2 << 20) + flight::MAX_MESSAGE_BYTES + FRAME_BYTES;

type Blocks = RangeInclusive<u32>;
type Reads = Vec<import::cursor::FileReads>;
type Names = BTreeMap<String, BTreeSet<String>>;
type Declarations = Vec<(u32, declared::Held)>;
type Records = Vec<(RecordedVersion, Option<Vec<u8>>)>;
type Times = Vec<Option<i64>>;
type Calls = Vec<(u32, Vec<u8>)>;

#[expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the SCALE derive casts variant indices to bytes and converts their tags"
)]
mod tags;
pub use tags::{Failure, Method};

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
        let status = Status::from(crate::wording(&error));
        Self::Status { code: i32::from(status.code()), message: String::from(status.message()) }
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
                "node call memory exceeds CALL_BYTES ({CALL_BYTES} bytes)"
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
    /// Whether this node serves runtime calls.
    pub executor: bool,
}

/// Joins an in-process loopback server thread after `Client::wire` closes its socket.
#[clippy::has_significant_drop]
#[derive(Debug)]
struct Loopback(Option<std::thread::JoinHandle<()>>);

impl Drop for Loopback {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            let (Ok(()) | Err(_)) = handle.join();
        }
    }
}

/// The worker's end of one statement.
#[derive(Debug)]
pub struct Client {
    open: Open,
    wire: Mutex<Wire>,
    loopback: Option<Loopback>,
}

impl Client {
    /// Reads the opening message. An empty publication has no head.
    pub fn connect(socket: UnixStream) -> Result<Option<Self>, Failure> {
        let mut wire = Wire::new(socket);
        Ok(wire.answer::<Option<Open>>()?.map(|open| Self {
            open,
            wire: Mutex::new(wire),
            loopback: None,
        }))
    }

    /// The immutable facts received at the start of the call.
    pub const fn open(&self) -> &Open {
        &self.open
    }
}

/// Connects an in-process statement client to a loopback boundary server for `head`.
pub(crate) fn loopback(
    view: ReadView,
    head: &Finalized,
    executor: Option<Arc<Executor>>,
) -> Result<Arc<Client>, DataFusionError> {
    let hash = head.hash();
    let Some(publication) = Publication::capture(view, Some(&BlockId::Hash(hash)), executor)
        .map_err(Failure::into_error)?
    else {
        return Err(Failure::MissingHead.into_error());
    };
    let (client, server) = UnixStream::pair().map_err(|error| Failure::from(error).into_error())?;
    #[expect(
        clippy::disallowed_methods,
        reason = "the loopback client owns and joins its server thread when its socket drops"
    )]
    let handle = std::thread::Builder::new()
        .name(String::from("sql-boundary-loopback"))
        .spawn(move || {
            let (Ok(()) | Err(_)) = serve(Arc::new(server), |socket| socket, Some(publication));
        })
        .map_err(|error| Failure::from(error).into_error())?;
    let Some(mut connected) = Client::connect(client).map_err(Failure::into_error)? else {
        return Err(Failure::MissingHead.into_error());
    };
    connected.loopback = Some(Loopback(Some(handle)));
    Ok(Arc::new(connected))
}

enum Capture {
    History(Box<import::History>),
    Rows(Box<import::Rows<file::Row>>),
    Definitions(Box<declared::Definitions>),
    Scan(Box<Scan>),
    Postings(Box<Postings>),
}

struct Node<Dest> {
    output: Arc<Mutex<Dest>>,
    clock: Result<Clock, Failure>,
    view: ReadView,
    head: Finalized,
    executor: Option<Arc<Executor>>,
    pin: Mutex<Option<Pin>>,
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
    executor: Option<Arc<Executor>>,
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
        executor: Option<Arc<Executor>>,
    ) -> Result<Option<Self>, Failure> {
        let Some(at) = view.finalized(requested)? else { return Ok(None) };
        let chain = view.store().chain();
        let tables = crate::tables::Tables::new(&view, at.clone());
        let code = match tables.code_error {
            Some(error) => Err(Failure::from(DataFusionError::from(&error))),
            None => Ok(tables.code),
        };
        let head = at.header();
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
            executor: executor.is_some(),
        };
        Ok(Some(Self { view, head: at, open: Arc::new(open), executor }))
    }
}

/// Serves one call. Returning releases its view, cursors, leases and runtime pin together.
pub fn serve<S: Send + Sync + 'static>(
    socket: Arc<S>,
    stream: fn(&S) -> &UnixStream,
    publication: Option<Publication>,
) -> Result<(), Failure> {
    let mut frames = Frames::new(Arc::clone(&socket), stream);
    let Some(publication) = publication else { return frames.reply(&Ok(None::<Open>)) };
    let reader = Arc::clone(&socket);
    let budget =
        Budget::try_new(CALL_BYTES)?.while_active(move || import::waiting(stream(&socket)));
    let open = Arc::clone(&publication.open);
    let output = Arc::new(Mutex::new(frames));
    let mut node = match Node::try_new(publication, budget, Arc::clone(&output)) {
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

/// Each row declares a request, its reply and the inputs for its socket law.
/// For example, `Gather gather(blocks: Vec<u32> = tests::timed()) -> Times` sends
/// `Request::Gather(Gather { blocks })` and dispatches to `Node::gather`.
macro_rules! requests {
    ($open:ident; $($variant:ident $([$($derive:ident),*])? $name:ident($($arg:ident: $ty:ty = $($sample:ident)::+ $(($($value:ident),*))? $(.$field:ident)?),*) -> $reply:ty $(=> $check:ident)? $(, $binding:ident)*;)*) => {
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
                self.wire.lock().call(&Request::$variant($variant { $($arg),* }))
            })*
        }
        impl Request {
            fn dispatch<S: Send + Sync + 'static>(self, node: &mut Node<Frames<S>>, charge: &mut Charge) -> Result<(), Failure> {
                match self { $(Self::$variant(args) => {
                    let reply = node.$name(args, charge);
                    node.output.lock().reply(&reply)
                }),* }
            }
        }
        #[cfg(test)] fn compare(client: &Client, direct: &mut Node<Vec<u8>>) {
            let $open = client.open();
            $(let $name = |direct: &mut Node<Vec<u8>>| {
                let mut charge = direct.budget.charge(0).unwrap();
                let inputs = || $variant { $($arg: $($sample)::+ $(($($value),*))? $(.$field)?),* };
                let expected = direct.$name(inputs(), &mut charge);
                let $variant { $($arg),* } = inputs();
                let actual = client.$name($($arg),*);
                let mut bytes = core::mem::take(&mut *direct.output.lock());
                let expected = expected.map(|value| { value.encode_to(&mut bytes); bytes });
                assert_eq!(actual.as_ref().map(Encode::encode).map_err(Clone::clone), expected, stringify!($name));
                actual
            };
            tests::sample!($name, direct $(=> $check)? $(, $binding)*);)*
        }
    };
}

requests! {
    open;
    Numbers numbers(hashes: Vec<H256> = tests::known(open)) -> Vec<Option<u32>> => numbers;
    Headers finalized(blocks: Vec<u32> = tests::points()) -> Vec<Option<Header>> => present;
    RequireState require_state_range(blocks: Blocks = tests::blocks()) -> ();
    RequireTime require_time(blocks: Blocks = tests::blocks()) -> ();
    Shorter shorter_durations(blocks: Blocks = tests::blocks()) -> bool;
    Gather gather(blocks: Vec<u32> = tests::timed()) -> Times => times;
    Resolve resolve(instants: Vec<(i128, String)> = tests::instants()) -> Vec<u32> => resolved;
    First first_time(blocks: Blocks = tests::blocks(), at_least_ms: i128 = i128::default()) -> u32;
    DeclaredNames declared_names(kind: Kind = Kind::Storage, states: Blocks = tests::states()) -> Names;
    Declared declarations(kind: Kind = Kind::Storage, pallet: String = tests::name().pallet, member: String = tests::name().name, through: u32 = tests::LAST) -> Declarations;
    Runs declaration_runs(kind: Kind = Kind::Extension, pallet: String = String::new(), member: String = String::new(), blocks: Blocks = tests::blocks()) -> Declarations;
    Timeline timeline(kind: Kind = Kind::Sources, pallet: String = String::new(), member: String = String::new(), blocks: Blocks = tests::blocks()) -> Vec<declared::Row>;
    Runtimes runtime_runs(blocks: Blocks = tests::blocks()) -> Vec<declared::Run>;
    PostState [Clone, Copy] post_state_runtime(block: u32 = tests::LAST) -> Option<declared::Run>;
    Selection [Clone, Copy] selection(block: u32 = tests::FIRST) -> (Blocks, declared::Runtime);
    Storage storage_at(name: declared::StorageName = tests::name(), block: u32 = tests::FIRST) -> declared::Resolved;
    Outers [Clone, Copy] outers_at(state: u32 = tests::FIRST, needed: declared::References = declared::References::default()) -> (Blocks, [Option<Stored>; 2]);
    Errors [Clone, Copy] errors_at(state: u32 = tests::FIRST) -> declared::ErrorsAt;
    StartDefinitions [Clone, Copy] definitions(kind: Kind = Kind::Storage, through: u32 = tests::LAST) -> Handle, names;
    NextDefinitions [Clone, Copy] next_definitions(id: Handle = names, limit: NonZeroU32 = NonZeroU32::MIN) -> Batch<NameRun<String, declared::Unread>> => definition;
    Layouts layouts(id: Handle = names, values: Vec<LayoutRequest> = tests::layout()) -> Vec<Option<(u32, [Option<Stored>; 2])>> => present;
    Executed executed_codes(states: Blocks = tests::states(), blocks: Blocks = tests::blocks()) -> Vec<declared::Execution>;
    RecordBatch records(hashes: Vec<[u8; 32]> = tests::hash(open), metadata: bool = true) -> Records => metadata;
    Point require_point(entry: Entry = tests::entry(), block: u32 = tests::FIRST) -> u32;
    Pairs point_pairs(entry: Entry = tests::entry(), pairs: Vec<(Option<Vec<u8>>, u32)> = tests::pairs(), provenance: Provenance = Provenance::Applied) -> (Vec<Option<file::Row>>, Reads);
    Writes key_write_ranges(entry: Entry = tests::entry(), key: Vec<u8> = tests::key(), blocks: Blocks = tests::blocks()) -> Vec<Blocks>;
    AsOf as_of_rows(entry: Entry = tests::entry(), block: u32 = tests::FIRST, prefix: Vec<u8> = tests::prefix(), rows: NonZeroU32 = NonZeroU32::MIN, provenance: Provenance = Provenance::Reported) -> Handle, point;
    NextPoint [Clone, Copy] next_point(id: Handle = point) -> Option<(Vec<file::Row>, Reads)>;
    StartHistory history(inputs: Vec<Requested> = tests::history()) -> Handle, history;
    Kept kept(id: Handle = history, entry: Entry = tests::entry(), blocks: Blocks = tests::blocks()) -> Batch<Blocks> => kept;
    Require require(id: Handle = history, entries: BTreeSet<Entry> = tests::entries(), blocks: Blocks = tests::blocks()) -> ();
    StartScan scan(id: Handle = history, storage: file::Storage = tests::changes(), blocks: Blocks = tests::blocks(), direction: Direction = Direction::Forward, prefix: Option<Vec<u8>> = None) -> Handle, versions, counter;
    Visit [Clone, Copy] visit(id: Handle = versions, rows: NonZeroU32 = NonZeroU32::MIN) -> (Batch<Version<Vec<u8>>>, Progress<Reads>) => rows;
    Count [Clone, Copy] count_storage(id: Handle = counter, rows: NonZeroU32 = NonZeroU32::MIN) -> (Option<u64>, Reads) => count;
    BlockHeaders headers(id: Handle = history, ranges: Vec<Blocks> = tests::ranges(), direction: Direction = Direction::Forward) -> (Batch<Vec<u8>>, (u64, u64, u64)) => rows;
    BlockBodies bodies(id: Handle = history, blocks: Vec<u32> = tests::points()) -> (Vec<Option<Vec<Vec<u8>>>>, u64) => bodies;
    Indexed indexed_from(entry: Entry = Entry::Extrinsics, occurrence: Occurrence = Occurrence::Hashes, first: u32 = tests::FIRST) -> Option<u32>;
    IndexSpan index_span(entry: Entry = Entry::Extrinsics, occurrence: Occurrence = Occurrence::Hashes, block: u32 = tests::FIRST) -> Blocks;
    Extent kept_extent(entry: Entry = tests::entry(), blocks: Blocks = tests::blocks(), direction: Direction = Direction::Forward) -> (Blocks, Option<Failure>);
    EncodingRun lookup_encoding_run(entry: Entry = Entry::Extrinsics, occurrence: Occurrence = Occurrence::Hashes, block: u32 = tests::FIRST) -> Blocks;
    PrepareLookup prepare_lookup(entry: Entry = Entry::Extrinsics, occurrence: Occurrence = Occurrence::Hashes, blocks: Blocks = tests::blocks(), direction: Direction = Direction::Forward) -> Lookup, lookup;
    Encoding [Clone, Copy] encoding(id: Handle = lookup.id, block: u32 = tests::FIRST) -> import::LookupDeclarations;
    Sources [Clone, Copy] source_names(id: Handle = lookup.id, block: u32 = tests::FIRST) -> (Blocks, Arc<declared::Definition>);
    Seek seek(id: Handle = lookup.id, prefix: Vec<u8> = tests::digest(), direction: Direction = Direction::Forward) -> ();
    NextPostings [Clone, Copy] postings(id: Handle = lookup.id, rows: NonZeroU32 = NonZeroU32::MIN) -> (Batch<(file::Row, bool)>, u64) => rows;
    PinBlocks pin(blocks: Vec<u32> = tests::points()) -> Vec<H256> => pins;
    RuntimeCalls runtime_calls(method: Method = tests::method(), inputs: Calls = tests::inputs()) -> Vec<Vec<u8>> => runtime;
    Release [Clone, Copy] release(id: Handle = versions) -> ();
}

impl<Dest: Output + Send + 'static> Node<Dest> {
    fn try_new(
        publication: Publication,
        mut budget: Budget,
        output: Arc<Mutex<Dest>>,
    ) -> Result<Self, Failure> {
        budget.spend(TRANSPORT_BYTES + size_of::<Self>())?;
        let budget = Arc::new(budget);
        let Publication { view, head, executor, open: _ } = publication;
        let clock = match view.clock() {
            Ok(clock) => Ok(clock.reader(budget.charge(0)?)),
            Err(error) => Err(Failure::from(error)),
        };
        Ok(Self {
            output,
            clock,
            view,
            head,
            executor,
            pin: Mutex::new(None),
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

    fn require_state_range(&self, request: RequireState, _charge: &Charge) -> Answer<RequireState> {
        let RequireState { blocks } = request;
        Ok(self.view.require_state_range(&self.head, &blocks)?)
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
            let mut column = arrow::array::BinaryBuilder::with_capacity(0, 0);
            let version = shukuzo_store::runtime::record(
                &self.view,
                &hash,
                if metadata { Some((&mut column, &mut held)) } else { None },
            )?;
            let built = column.finish();
            let bytes = if metadata { Some(built.value(0)) } else { None };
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

    fn pin(&self, request: PinBlocks, charge: &Charge) -> Streamed<PinBlocks> {
        self.batch(request.blocks, charge, |block| {
            Ok(Pin::at(&self.pin, &self.view, &self.head, block)?)
        })
    }

    fn runtime_calls(&self, request: RuntimeCalls, charge: &mut Charge) -> Streamed<RuntimeCalls> {
        let RuntimeCalls { method, inputs } = request;
        let (kind, name, export) = match &method {
            Method::Api { name, export } => (Function::Api, name, export.as_str()),
            Method::View(name) => {
                (Function::View, name, frame_decode::view_functions::RUNTIME_API_NAME)
            }
        };
        let Some(executor) = &self.executor else {
            return Err(Failure::from(DataFusionError::Plan(format!(
                "{} {name} needs the node's runtime executor",
                kind.kind()
            ))));
        };
        Sink::<RuntimeCalls, _>::new(&mut *self.output.lock()).start(&sink::count(inputs.len()));
        let delivered = Arc::new(Mutex::new(false));
        for (block, data) in inputs {
            import::check(charge)?;
            let hash = Pin::at(&self.pin, &self.view, &self.head, block).map_err(|error| {
                error.context(format!("{} {name} at block {block}", kind.kind()))
            })?;
            if matches!(kind, Function::View) {
                call::require_view(executor.as_ref(), &self.view, &(hash, block), name, charge)?;
            }
            let output = Arc::clone(&self.output);
            let received = Arc::clone(&delivered);
            let consume = shukuzo_executor::OutputAdmission::new(move |bytes| {
                Sink::<RuntimeCalls, _>::new(&mut *output.lock()).row(bytes);
                *received.lock() = true;
                Some(Vec::new())
            });
            let rest =
                call::output::invoke(executor.as_ref(), &(hash, block), &(export, &data), consume)
                    .map_err(|error| {
                        error.context(format!("{} {name} at block {block}", kind.kind()))
                    })?;
            if !rest.is_empty() || !core::mem::take(&mut *delivered.lock()) {
                return Err(Failure::from(DataFusionError::Internal(String::from(
                    "executor did not deliver its output",
                ))));
            }
        }
        Ok(Sink::<RuntimeCalls, _>::new(&mut *self.output.lock()).finish(&()))
    }

    fn keep<T>(&mut self, value: T, wrap: fn(Box<T>) -> Capture) -> Result<Handle, Failure> {
        let id = Handle(self.next);
        let entry = shukuzo_store::availability::tree_bytes::<(Handle, Capture, Charge)>(1)?;
        let charge = self.budget.charge(size_of::<T>() + entry)?;
        self.next = self.next.checked_add(1).ok_or(Failure::InvalidHandle)?;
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
