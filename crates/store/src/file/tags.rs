//! SCALE tags of catalogue and packed files.

use core::ops::RangeInclusive;

use parity_scale_codec::{Decode, DecodeWithMemTracking, Encode};
use shukuzo_core::merkle::Entry;

/// A state history file's contents for one storage entry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Decode, DecodeWithMemTracking, Encode)]
pub enum Storage {
    /// The entry's changes over a block range.
    #[codec(index = 0)]
    Changes(Entry),
    /// The entry's complete state at one block.
    #[codec(index = 1)]
    Snapshot(Entry),
}

/// A chain history file's contents, whose tags follow those of [`Storage`] in a [`crate::file::Kind`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Decode, DecodeWithMemTracking, Encode)]
pub enum Chain {
    /// A full canonical boundary inventory at the first domain block, then changes whose
    /// Prefix and `ChildRoots` nodes are standalone suffix roots at their entry's full key depth.
    /// Short rows keep their inline value or V1 hash; a deletion removes the entry.
    #[codec(index = 2)]
    Merkle,
    /// Canonical headers, bodies and justifications.
    #[codec(index = 3)]
    Block,
}

/// Files block facts; this value does not authenticate a file.
#[derive(Debug, Clone, PartialEq, Eq, Decode, DecodeWithMemTracking, Encode)]
pub enum Range {
    /// The complete state at one block.
    #[codec(index = 0)]
    Snapshot(u32),
    /// Changes over a block range.
    #[codec(index = 1)]
    Changes(RangeInclusive<u32>),
    /// A drained segment, replaced by its range merge. Its file declares the
    /// `Changes` range of the same blocks.
    #[codec(index = 2)]
    Segment(RangeInclusive<u32>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub(crate) enum Kind {
    #[codec(index = 0)]
    Changes,
    #[codec(index = 1)]
    Snapshot,
    #[codec(index = 2)]
    Merkle,
    #[codec(index = 3)]
    Bodies,
    #[codec(index = 4)]
    Block,
    #[codec(index = 5)]
    Index,
}

/// The role of one entry region. Index roles keep changes distinct from snapshots.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, DecodeWithMemTracking, Encode,
)]
pub(crate) enum RegionRole {
    /// One storage entry's changes per block.
    #[codec(index = 0)]
    Changes,
    /// One storage entry's full rows at the range's first block.
    #[codec(index = 1)]
    Snapshot,
    /// The merkle values at the range's first block, then their changes.
    #[codec(index = 2)]
    Merkle,
    /// Block bodies' extrinsics.
    #[codec(index = 3)]
    Bodies,
    /// Headers and their justifications.
    #[codec(index = 4)]
    Block,
    /// One key index entry's changes per block.
    #[codec(index = 5)]
    IndexChanges,
    /// One key index entry's full rows at the range's first block.
    #[codec(index = 6)]
    IndexSnapshot,
    /// The file's Keys dictionary, which its paged regions bind by CRC32C.
    #[codec(index = 7)]
    Dictionary,
}
