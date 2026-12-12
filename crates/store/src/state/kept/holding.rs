//! Source boundaries selected from one committed catalogue and its published intervals.

use crate::block::Key;
use crate::file::Kind;
use crate::import::Direction;
use crate::import::history::point::Catalogued;
use crate::store::{Committed, Published};
use crate::{StoreError, file};
use shukuzo_core::merkle::Entry;
use sp_core::H256;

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

impl Holding<'_> {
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
        if let Some(start) = published.complete.filter(|start| *start <= self.block) {
            return Some(start);
        }
        published
            .validated
            .filter(|end| self.block <= *end)
            .and_then(|end| start(published, end))
            .filter(|start| *start <= self.block)
    }

    /// The first block covered by the authenticated source of this body.
    pub(crate) fn body_start(&self, blocks_per_file: u32) -> Result<Option<u32>, StoreError> {
        let body = self.body(blocks_per_file, None)?;
        Ok(body.map(|source| match source {
            either::Either::Left(FiledBody::Changes(file)) => {
                *file.row().1.record().range.blocks().start()
            }
            either::Either::Left(FiledBody::Genesis | FiledBody::Snapshot(_))
            | either::Either::Right(_) => self.block,
        }))
    }

    /// The body captured by the native range, its snapshot, or the open row. A block above the
    /// finalized state can have a filed body, but an open row there can still belong to a fork.
    pub(crate) fn body(
        &self,
        blocks_per_file: u32,
        hash: Option<&H256>,
    ) -> Result<Option<Body<'_>>, StoreError> {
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

/// Where the values of an entry at a block begin: the block its changes files serve the values
/// after, and the snapshot holding the values there where one does.
pub(crate) enum HistoryAnchor<'catalogue> {
    /// The entry's latest snapshot at or before the block within the block's interval.
    Snapshot(Catalogued<'catalogue>),
    /// The entry is empty at this block: an inventory proves it, or the base of the block's
    /// interval, which holds every entry its interval keeps, holds no snapshot of it.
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

/// The sources of `entry`'s values at `block` that `catalogue`, `published`'s or a clone of it,
/// holds: the entry's latest snapshot at or before the block and not before the base of the
/// block's interval ([`base`]) or `absent`, the inventory's last block at or before it proving the
/// entry empty. Inside an interval with a base no version below the base answers: the base holds
/// every entry the interval keeps, so a kept entry without a snapshot from there is empty there,
/// and [`super::baseline`] refuses an entry the interval does not keep. Every read of an entry's history
/// at a block selects its sources here, so no read composes history across the blocks
/// validation has not reached.
pub(crate) fn source<'catalogue>(
    published: &Published,
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
    absent: Option<u32>,
) -> HistoryAnchor<'catalogue> {
    bounded(published, latest(catalogue, entry, block), block, absent)
}

/// The entry's latest snapshot at or before `block` that `catalogue` holds: the one catalogue
/// lookup each selection of an entry's sources makes.
pub(crate) fn latest<'catalogue>(
    catalogue: &'catalogue crate::store::Catalogue,
    entry: &Entry,
    block: u32,
) -> Option<Catalogued<'catalogue>> {
    crate::probe::count(crate::probe::Site::SnapshotLookup, 1);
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
    absent: Option<u32>,
) -> HistoryAnchor<'catalogue> {
    let after = absent.max(base(published, block));
    let snapshot = latest.filter(|latest| after.is_none_or(|after| latest.key.1 >= after));
    match (snapshot, after) {
        (Some(snapshot), _) => HistoryAnchor::Snapshot(snapshot),
        (None, Some(after)) => HistoryAnchor::Absent(after),
        (None, None) => HistoryAnchor::Unbounded,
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

/// The block from which a store keeping every entry keeps every entry's history at `block`: W
/// while validation has not reached it, else the history start, the earliest kept `:code`
/// snapshot, which pruning keeps before every kept changes file of an entry it holds no snapshot
/// of; `None` where it keeps none at or before `block`. A reconstruction reads an entry without a
/// snapshot as empty from here ([`super::baseline`]) and an admission admits no earlier block, so the two
/// cannot disagree.
pub(crate) fn start(published: &Published, block: u32) -> Option<u32> {
    base(published, block).or_else(|| history(&published.catalogue, block))
}

/// W where `block` lies in its interval while validation has not reached it ([`warp`]); `None`
/// where the block's interval reaches down to the history start.
pub(crate) fn base(published: &Published, block: u32) -> Option<u32> {
    warp(published).filter(|target| *target <= block)
}

/// W while validation has not reached it: the published history then holds two intervals, the
/// validated prefix and the blocks from W, and W's imported state is complete for every entry its
/// interval keeps, an entry without a row in W's snapshot being empty there. The two merge in the
/// one join that advances validation to W.
pub(crate) fn warp(published: &Published) -> Option<u32> {
    published
        .complete
        .filter(|target| published.validated.is_none_or(|validated| validated < *target))
}

/// The history start at or before `block`: the earliest kept `:code` snapshot, which pruning
/// keeps before every kept changes file of an entry it holds no snapshot of.
pub(crate) fn history(catalogue: &crate::store::Catalogue, block: u32) -> Option<u32> {
    let code = Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned());
    let start = Kind::Storage(file::Storage::Snapshot(code));
    catalogue.nearest(&start, ..=block, Direction::Forward).map(|((_, at), _)| *at)
}
