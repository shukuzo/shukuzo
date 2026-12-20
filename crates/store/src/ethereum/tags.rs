//! SCALE-encoded Ethereum lookup query and result types.

use parity_scale_codec::{Decode, Encode};
use sp_core::H256;

/// Which Ethereum identity a caller is finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum Target {
    /// An Ethereum block header hash.
    Block,
    /// A signed Ethereum transaction hash.
    Transaction,
}

/// Which retained native branches an Ethereum hash may name.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum Scope {
    /// Only the canonical best chain.
    Canonical,
    /// Canonical history and retained forks.
    Retained,
}

/// A query over one native publication and the forks it holds.
#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub enum Lookup {
    /// No source in the selected history contains the hash.
    Absent,
    /// Some native headers or Ethereum identities in them are unavailable.
    Incomplete,
    /// A unique occurrence in kept sources. Its transaction position is absent for a block.
    Found {
        /// The native header that commits the occurrence.
        native: H256,
        /// The Ethereum transaction index when looking up a transaction.
        position: Option<u32>,
    },
    /// Two different occurrences of the same identity are visible.
    Ambiguous,
}
