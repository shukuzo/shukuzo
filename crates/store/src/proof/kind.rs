#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive writes the variant index as a cast and a conversion this code cannot name"
)]

use crate::file::File;
use core::ops::RangeInclusive;
use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::Entry;
use sp_storage::ChildInfo;
use sp_trie::StorageProof;
use std::collections::BTreeSet;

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
        /// The encoded merkle values at each block of the range.
        merkle: Vec<(u32, Vec<u8>)>,
        /// The immutable history files over the range.
        files: Vec<File>,
    },
}
