use parity_scale_codec::{Decode, Encode};
use shukuzo_store::import::Occurrence;

/// The exposed SQL name travels with the call so a failed batch names the exact invocation.
#[derive(Debug, Decode, Encode)]
pub enum Method {
    /// A runtime API and its exported name.
    Api {
        /// SQL name.
        name: String,
        /// Runtime export.
        export: String,
    },
    /// A view dispatched by the runtime's view API.
    View(String),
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
