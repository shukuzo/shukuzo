//! Source boundaries selected from one committed catalogue and its published intervals.

use core::ops::RangeInclusive;
use std::sync::Arc;

use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;
use crate::block::Key;
use crate::file::raw::paged::Decoding;
use crate::file::raw::{Pages, Reads};
use crate::file::{self, Kind};
use crate::import::Direction;
use crate::import::history::point::Catalogued;
use crate::store::{Committed, Published};

#[cfg(test)]
mod tests;

/// The finalized sources at one block in a committed view. Each projection is lazy, so a
/// body lookup does not resolve any state and a state lookup does not open the body table.
pub(crate) struct Holding<'view> {
    pub committed: &'view Committed,
    pub block: u32,
}

/// The authenticated body of a finalized block, including a present empty body.
pub(crate) enum FiledBody<'view> {
    Genesis,
    Changes(&'view crate::pin::RangeFile),
    Snapshot(&'view crate::pin::Kept),
}

pub(crate) type Body<'view> =
    either::Either<FiledBody<'view>, redb::AccessGuard<'static, &'static [u8]>>;

impl<'view> Holding<'view> {
    /// The complete anchor of the connected state component serving this block.
    pub(crate) fn state(&self) -> Option<u32> {
        if self.block < self.committed.published.first_kept {
            return None;
        }
        self.component()
    }

    /// The complete state component before applying the public retention bound.
    pub(crate) fn component(&self) -> Option<u32> {
        let published = &self.committed.published;
        let head = published.committed?.number();
        if self.block > head {
            return None;
        }
        published.complete.filter(|start| *start <= self.block)
    }

    /// The blocks covered by the authenticated source of this body.
    pub(crate) fn body_span(
        &self,
        blocks_per_file: u32,
    ) -> Result<Option<RangeInclusive<u32>>, StoreError> {
        let body = self.body(blocks_per_file, None)?;
        Ok(body.map(|source| match source {
            either::Either::Left(FiledBody::Changes(file)) => file.row().1.record().range.blocks(),
            either::Either::Left(FiledBody::Genesis | FiledBody::Snapshot(_))
            | either::Either::Right(_) => self.block..=self.block,
        }))
    }

    /// The body captured by the native range, its snapshot, or the open row. A block above the
    /// finalized state can have a filed body, but an open row there can still belong to a fork.
    pub(crate) fn body(
        &self,
        blocks_per_file: u32,
        hash: Option<&H256>,
    ) -> Result<Option<Body<'view>>, StoreError> {
        let number = self.block;
        if number == 0 {
            return Ok(Some(either::Either::Left(FiledBody::Genesis)));
        }
        let published = &self.committed.published;
        let range = number / blocks_per_file;
        let files =
            crate::import::history::point::sources(&published.catalogue, &Entry::Extrinsics, range);
        let selected =
            files.rev().find(|file| file.row().1.record().range.blocks().contains(&number));
        if let Some(file) = selected {
            return Ok(Some(either::Either::Left(FiledBody::Changes(file))));
        }
        let snapshot = (Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics)), number);
        let record = published.catalogue.get(&snapshot);
        if let Some(record) = record {
            return Ok(Some(either::Either::Left(FiledBody::Snapshot(record))));
        }
        if published.committed.is_none_or(|head| number > head.number()) {
            return Ok(None);
        }
        let bodies = self.committed.bodies()?;
        let row = match hash {
            Some(hash) => bodies.get(Key { number, hash: hash.0 })?,
            None => {
                let from = Key { number, hash: [0; size_of::<H256>()] };
                let to = Key { number, hash: [u8::MAX; size_of::<H256>()] };
                bodies.range(from..=to)?.next().transpose()?.map(|(_, row)| row)
            }
        };
        Ok(row.map(either::Either::Right))
    }
}

/// Reads bodies of one publication, a block at a time. The file of the last body read stays open
/// for the next, and `charge` holds its reader.
pub(crate) struct Bodies<'view> {
    chain: &'view crate::chain::Chain,
    published: &'view Committed,
    open: Option<(&'view crate::pin::Kept, Pages<'view>)>,
    decoding: Decoding,
    charge: Charge,
    /// The bytes the readers of earlier files requested.
    requested: u64,
}

impl<'view> Bodies<'view> {
    pub(crate) fn new(
        chain: &'view crate::chain::Chain,
        published: &'view Committed,
        charge: Charge,
    ) -> Self {
        let decoding = Decoding::default();
        Self { chain, published, open: None, decoding, charge, requested: 0 }
    }

    /// The bytes the reads of files requested.
    pub(crate) fn requested(&self) -> u64 {
        let open = self.open.as_ref().map(|(_, pages)| pages.reads().requested_bytes);
        self.requested + open.unwrap_or(0)
    }

    /// `with` over the body the publication holds at finalized block `number`, whose hash a read
    /// by hash names, as the network encodes it; `None` where it holds none, as for the
    /// bootstrap's unavailable body. Genesis has the empty body the SDK's genesis block builder
    /// gives it (`substrate/client/chain-spec/src/genesis_block.rs:61-78`).
    pub(crate) fn read<T, F: FnOnce(&[u8], crate::block::Refuse) -> Result<T, StoreError>>(
        &mut self,
        number: u32,
        hash: Option<&H256>,
        with: F,
    ) -> Result<Option<T>, StoreError> {
        let holding = self.published.holding(number);
        let Some(body) = holding.body(self.chain.blocks_per_file(), hash)? else {
            return Ok(None);
        };
        let (kept, range) = match body {
            either::Either::Left(FiledBody::Genesis) => {
                return with(&[0], crate::block::damaged).map(Some);
            }
            either::Either::Right(row) => {
                return with(row.value(), crate::block::damaged).map(Some);
            }
            either::Either::Left(FiledBody::Changes(file)) => (file.row().1, Some(file)),
            either::Either::Left(FiledBody::Snapshot(kept)) => (kept, None),
        };
        let pages = match self.open.take() {
            Some((held, pages)) if core::ptr::eq(held, kept) => pages,
            closed => {
                self.requested +=
                    closed.map(|(_, pages)| pages.reads().requested_bytes).unwrap_or(0);
                self.open(kept, range)?
            }
        };
        let (_, pages) = self.open.insert((kept, pages));
        crate::block::file_body(pages, &mut self.decoding, number, with).map(Some)
    }

    /// The reader of `kept`, the file `range` names or a snapshot.
    fn open(
        &mut self,
        kept: &'view crate::pin::Kept,
        range: Option<&crate::pin::RangeFile>,
    ) -> Result<Pages<'view>, StoreError> {
        let genesis = self.chain.genesis_hash();
        let (pin, (region, reads)) = match range {
            Some(file) => {
                let found = match file.region() {
                    Some(region) => (Arc::clone(region), Reads::default()),
                    None => file.find(&genesis)?,
                };
                (kept.held(&genesis, &file.row().0.0), found)
            }
            None => {
                let kind = Kind::Storage(file::Storage::Snapshot(Entry::Extrinsics));
                let pin = kept.held(&genesis, &kind);
                let found = pin.region()?;
                (pin, found)
            }
        };
        let workspace = pin.region_bytes(&region)?;
        self.charge.resize(workspace)?;
        pin.into_region(&region, reads, workspace)
    }
}

/// Where the values of an entry at a block begin: the block its changes files serve the values
/// after, and the snapshot holding the values there where one does.
pub(crate) enum HistoryAnchor<'catalogue> {
    /// The entry's latest snapshot at or before the block within the block's interval.
    Snapshot(Catalogued<'catalogue>),
    /// The interval starts without a snapshot of this entry.
    Absent(u32),
    /// The block's interval reaches down to the history start and nothing bounds the entry's
    /// changes within it: every version from the start answers.
    Unbounded,
}

impl<'catalogue> HistoryAnchor<'catalogue> {
    /// The block the entry's changes files serve the values after, `None` where every version
    /// from the history start does.
    pub(crate) fn boundary(&self) -> Option<u32> {
        match self {
            Self::Snapshot(snapshot) => Some(snapshot.key.1),
            Self::Absent(at) => Some(*at),
            Self::Unbounded => None,
        }
    }

    pub(crate) fn snapshot(&self) -> Option<Catalogued<'catalogue>> {
        match self {
            Self::Snapshot(snapshot) => Some(*snapshot),
            Self::Absent(_) | Self::Unbounded => None,
        }
    }
}

/// The latest snapshot of the entry within the block's interval, or its empty base.
/// Only a snapshot from this history can supply a value at its start.
pub(crate) fn source<'catalogue>(
    published: &Published,
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
) -> HistoryAnchor<'catalogue> {
    bounded(published, latest(catalogue, entry, block), block)
}

/// The entry's latest snapshot at or before `block` that `catalogue` holds: the one catalogue
/// lookup each selection of an entry's sources makes.
pub(crate) fn latest<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
) -> Option<Catalogued<'catalogue>> {
    let kind = Kind::Storage(file::Storage::Snapshot(entry.clone()));
    catalogue
        .nearest(&kind, ..=block, Direction::Reverse)
        .map(|(key, held)| Catalogued { key, held })
}

/// The block a walk over `entry` up from `block` starts at: the entry's latest snapshot at or
/// before `block`, or else `block`.
pub(crate) fn floor(catalogue: &crate::store::Catalogue, entry: &Entry, block: u32) -> u32 {
    latest(catalogue, entry, block).map(|snapshot| snapshot.key.1).unwrap_or(block)
}

/// The sources [`source`] selects at `block` from `latest`, the entry's latest snapshot at or
/// before it.
pub(crate) fn bounded<'catalogue>(
    published: &Published,
    latest: Option<Catalogued<'catalogue>>,
    block: u32,
) -> HistoryAnchor<'catalogue> {
    if let Some(snapshot) = latest
        && published.complete.is_none_or(|start| snapshot.key.1 >= start)
    {
        return HistoryAnchor::Snapshot(snapshot);
    }
    match published.complete.filter(|start| *start <= block) {
        Some(first) => HistoryAnchor::Absent(first),
        None => HistoryAnchor::Unbounded,
    }
}

/// Where a publication holds a block's Merkle values.
pub(crate) enum MerkleSource<'pin> {
    /// The flat rows and generations above the drained state.
    Flat,
    /// The Merkle file whose blocks include the block.
    File(&'pin crate::pin::Kept),
}

/// Where `published` holds the Merkle values of block `at`, the one place [`super::merkle`] reads them
/// from and an interval proof's admission asks: `None` where it holds them nowhere.
pub(crate) fn merkle_source(published: &Published, at: u32) -> Option<MerkleSource<'_>> {
    if flat_available(published, at) {
        return Some(MerkleSource::Flat);
    }
    merkle_file(published, at).map(MerkleSource::File)
}

/// The Merkle file whose blocks include `at`: the nearest at or before it.
pub(crate) fn merkle_file(published: &Published, at: u32) -> Option<&crate::pin::Kept> {
    let kind = Kind::Chain(file::Chain::Merkle);
    // reason: a merkle file answers only its own blocks, as for single values.
    published
        .catalogue
        .nearest(&kind, ..=at, Direction::Reverse)
        .filter(|(_, record)| *record.record().range.blocks().end() >= at)
        .map(|(_, record)| record)
}

pub(crate) fn flat_available(published: &Published, block: u32) -> bool {
    published.committed.is_some_and(|head| published.drained() <= block && block <= head.number())
}
