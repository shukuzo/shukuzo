use bytes::Bytes;
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::Occurrence;

/// Node-side tag filter applied to an `Occurrence::Events` posting seek.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum EventFilter {
    /// Intersect `Events(member)` with `EventNames` on `event_entry` for these sorted unique tags.
    Intersect {
        /// The storage entry holding `System.Events` for this runtime.
        event_entry: Entry,
        /// Sorted unique `[pallet, variant]` tags to match.
        tags: Vec<[u8; 2]>,
    },
    /// Filter `Events(member)` postings in `N` without opening `EventNames` cursors.
    Broad {
        /// Sorted unique pallet discriminants matched whole.
        pallets: Vec<u8>,
        /// Sorted unique `[pallet, variant]` tags matched individually.
        arms: Vec<[u8; 2]>,
    },
}

/// Companion `events/H256` lookup for 12-zero-padded `EVM.Log` topics.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub struct TopicCompanion {
    /// The `H256` index entry (`Entry::Index(h256_path())`).
    pub entry: Entry,
    /// Encoded `[0u8; 12] || addr20` prefix in `entry`'s `TypeDomain`.
    pub prefix: Vec<u8>,
    /// The storage entry holding `System.Events` for this runtime.
    pub event_entry: Entry,
    /// The `[pallet, variant]` discriminant of `EVM.Log`.
    pub tag: [u8; 2],
}

/// Refusals whose block determines the reader's next step retain it on the wire.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Failure {
    /// The imported state has no earlier state.
    MissingParent(u32),
    /// The occurrence was not indexed.
    UnknownIndex(u32),
    /// The index lacks rows for a kept block.
    MissingIndexRows {
        /// The occurrence family.
        index: Occurrence,
        /// The first block lacking rows.
        block: u32,
    },
    /// Key membership changed and the keys index is still draining.
    KeysPending(u32),
    /// The block is no longer served.
    MissingHistory(u32),
    /// No state has been imported.
    MissingHead,
    /// A worker used a handle outside its lifetime or for another kind of read.
    InvalidHandle,
    /// The Flight status and the words returned by the node.
    Status {
        /// gRPC status code.
        code: i32,
        /// The reason for the refusal.
        message: String,
    },
    /// The call exhausted its own account.
    Limit,
    /// An invalid SCALE frame.
    Malformed,
    /// The frame did not fit its allowance.
    Oversized,
    /// The other end closed before answering.
    Closed,
}

/// The keys a scan reads.
#[derive(Debug, Clone, Decode, Encode)]
pub enum Sought {
    /// These keys, whose writes the store knows the blocks of.
    Keys(Vec<Vec<u8>>),
    /// Every key under one of these.
    Prefixes(Vec<Vec<u8>>),
}

/// What a scan answers of the rows it reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum Wanted {
    /// The writes themselves.
    Rows,
    /// How many there are.
    Count,
}

/// The SQL statement and undecoded bound parameters, or a raw Flight SQL discovery command.
#[derive(Debug, Clone, Decode, Encode)]
pub enum QueryPayload {
    /// A SQL statement with optional length-delimited `FlightData` parameter messages.
    Sql {
        /// SQL statement text.
        sql: String,
        /// Undecoded parameter binding messages (`FlightData` schema + row), empty when unbound.
        parameters: Vec<u8>,
    },
    /// Prost-encoded Flight SQL `Any` command for metadata discovery.
    Discovery(Vec<u8>),
}

/// The operation a worker executes for one Flight call.
#[derive(Debug, Clone, Decode, Encode)]
pub enum Task {
    /// Plan a prepared statement and report its dataset and parameter schemas.
    Prepare {
        /// SQL statement text.
        sql: String,
    },
    /// Compute the Arrow IPC schema of a SQL statement or discovery command.
    Describe {
        /// Query or discovery payload to describe.
        query: QueryPayload,
    },
    /// Execute a SQL statement or discovery command and stream `FlightData` frames.
    Execute {
        /// Query or discovery payload to execute.
        query: QueryPayload,
    },
}

/// Final answer frame sent by a worker before exiting cleanly.
#[derive(Debug, Decode, Encode)]
pub enum Terminal {
    /// SQL execution completed with measured resource totals.
    Cost {
        /// Distinct blocks read.
        blocks: u64,
        /// Bytes fetched from storage.
        bytes: u64,
        /// Peak mapped worker memory in bytes, or `None` where no process has a bound.
        peak: Option<u64>,
    },
    /// Discovery execution completed with no SQL cost trailer.
    Done,
    /// Refusal or caught panic formatted as a gRPC status.
    Refusal {
        /// gRPC status code.
        code: i32,
        /// Error message.
        message: String,
    },
    /// Arrow IPC schema bytes for `Describe`.
    Schema(Vec<u8>),
    /// Dataset and parameter Arrow IPC schema bytes for `Prepare`.
    Prepared {
        /// Arrow IPC dataset schema bytes (empty when deferred).
        dataset: Vec<u8>,
        /// Arrow IPC parameter schema bytes (empty when deferred).
        parameters: Vec<u8>,
    },
}

/// SCALE-encoded Arrow IPC Flight message carried over `shukuzo_store::frame`.
#[derive(Debug, Decode, Encode)]
pub struct FlightFrame {
    /// Arrow IPC message header bytes.
    pub data_header: Bytes,
    /// Arrow IPC message body bytes.
    pub data_body: Bytes,
    /// Optional Arrow IPC application metadata bytes.
    pub app_metadata: Bytes,
}

/// One framed answer (`FlightData` or [`Terminal`]) streamed over a Flight socket.
#[derive(Debug, Decode, Encode)]
pub enum AnswerFrame {
    /// One encoded Arrow IPC Flight payload.
    FlightData(FlightFrame),
    /// Final answer ending the statement cleanly or with a worker-side refusal.
    End(Terminal),
}
