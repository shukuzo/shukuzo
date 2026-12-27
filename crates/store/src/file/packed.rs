//! The packed container of SHUKUZO 3.11: one physical file's binding, its regions and their
//! directory.

pub(crate) mod directory;
#[cfg(test)]
mod tests;
mod write;

pub(crate) use directory::{Directory, Footer, Location, Region, RegionKey, find_region};
use parity_scale_codec::{Decode as _, Encode as _};
use sp_core::H256;
pub(crate) use write::{Arrays, Facts, Finished, Packed};

use crate::StoreError;
use crate::file::raw::PayloadKind;
pub(crate) use crate::file::raw::paged::write::Sampling;
pub(crate) use crate::file::tags::{Kind, RegionRole};
use crate::file::{self, Range};

impl Kind {
    pub(crate) fn of(kind: &file::Kind) -> Self {
        // reason: the dictionary is the one role no catalogue kind names.
        RegionRole::of(kind).physical().expect("a catalogue kind names a row region")
    }

    pub(crate) fn payload(self) -> PayloadKind {
        match self {
            Self::Changes | Self::Snapshot => PayloadKind::Storage,
            Self::Merkle => PayloadKind::Merkle,
            Self::Bodies => PayloadKind::Extrinsic,
            Self::Block => PayloadKind::Block,
            Self::Index => PayloadKind::Index,
        }
    }

    /// The blocks a file of this kind over `range` spans: a Merkle changes file starts at its
    /// verification base, the block before its range.
    pub(crate) fn domain(self, range: &Range) -> file::Domain {
        let blocks = range.blocks();
        let first = match (self, range) {
            (Self::Merkle, Range::Changes(_) | Range::Segment(_)) => {
                blocks.start().saturating_sub(1)
            }
            (Self::Merkle, Range::Snapshot(_))
            | (Self::Changes | Self::Snapshot | Self::Bodies | Self::Block | Self::Index, _) => {
                *blocks.start()
            }
        };
        file::Domain { first, last: *blocks.end() }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Binding {
    pub chain: H256,
    pub kind: Kind,
    pub range: Range,
}

/// Width in blocks of the largest aligned span an Index file may cover.
pub(crate) const TOP: u32 = 524_288;

impl Binding {
    /// The most bytes a binding encodes to: its chain, its kind, a range of blocks and the blocks
    /// per file.
    pub(crate) const BYTES: usize = size_of::<H256>()
        + size_of::<u8>()
        + (size_of::<u8>() + 2 * size_of::<u32>())
        + size_of::<u32>();

    pub(crate) fn read(
        mut bytes: &[u8],
        chain: &H256,
        blocks_per_file: u32,
    ) -> Result<Self, StoreError> {
        let found = H256::decode(&mut bytes)?;
        let kind = Kind::decode(&mut bytes)?;
        let range = Range::decode(&mut bytes)?;
        let declared = u32::decode(&mut bytes)?;
        let sized = declared != 0 && declared == blocks_per_file;
        if found != *chain || !sized || !bytes.is_empty() {
            return Err(StoreError::BindingMismatch);
        }
        let valid = match (&range, kind) {
            (Range::Snapshot(_), Kind::Snapshot | Kind::Merkle | Kind::Bodies | Kind::Index) => {
                true
            }
            (
                Range::Changes(blocks),
                Kind::Changes | Kind::Merkle | Kind::Bodies | Kind::Block | Kind::Index,
            ) => {
                let width = if kind == Kind::Index { TOP } else { declared };
                blocks.start() <= blocks.end() && blocks.start() / width == blocks.end() / width
            }
            // reason: a segment's file declares the changes range of its blocks.
            (Range::Snapshot(_), Kind::Changes | Kind::Block)
            | (Range::Changes(_), Kind::Snapshot)
            | (Range::Segment(_), _) => false,
        };
        if !valid {
            return Err(StoreError::BindingMismatch);
        }
        Ok(Self { chain: found, kind, range })
    }

    pub(crate) fn bytes(&self, blocks_per_file: u32) -> Vec<u8> {
        let mut bytes = (self.chain, self.kind).encode();
        self.range.file().encode_to(&mut bytes);
        blocks_per_file.encode_to(&mut bytes);
        bytes
    }

    pub(crate) fn domain(&self) -> file::Domain {
        self.kind.domain(&self.range)
    }
}
