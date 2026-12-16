//! The kinds of storage a proof can carry.

#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive writes the variant index as a cast and a conversion this code cannot name"
)]

use core::ops::RangeInclusive;
use std::collections::BTreeSet;

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::Entry;
use sp_storage::ChildInfo;
use sp_trie::StorageProof;

use crate::file::File;

/// The storage a proof covers.
#[derive(Debug, Clone, Decode, Encode)]
pub enum Kind {
    /// Storage rows at one block with their trie proof.
    Point {
        /// The proven block.
        block: u32,
        /// The child trie the rows belong to, if any.
        child: Option<ChildInfo>,
        /// Each key with its value, `None` where absent.
        rows: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        /// The trie proof of the rows against the block's state root.
        proof: StorageProof,
    },
    /// The history files of storage entries over a block range.
    Interval {
        /// The proven block range.
        blocks: RangeInclusive<u32>,
        /// The storage entries the files hold.
        entries: BTreeSet<Entry>,
        /// The merkle values over the range.
        merkle: Merkle,
        /// The immutable history files over the range.
        files: Vec<File>,
    },
}

/// Merkle values over consecutive blocks: the first block's in full, and each later block's as
/// its changes from the block before it.
#[derive(Debug, Clone, Decode, Encode)]
pub struct Merkle {
    /// The first block.
    pub first: u32,
    /// The encoded merkle values at `first`.
    pub values: Vec<u8>,
    /// The encoded changes of each block after `first`, in block order.
    pub changes: Vec<Vec<u8>>,
}

impl Merkle {
    /// The blocks the values cover; `None` past the last block number.
    pub fn blocks(&self) -> Option<RangeInclusive<u32>> {
        let later = u32::try_from(self.changes.len()).ok()?;
        Some(self.first..=self.first.checked_add(later)?)
    }
}
