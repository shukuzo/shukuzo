//! Occurrences kept beside a committed block and grouped for a file.

use core::ops::RangeInclusive;
use std::borrow::Cow;
use std::collections::BTreeMap;

use parity_scale_codec::{Decode, Encode};
use shukuzo_core::merkle::{Entry, StorageBytes};

use crate::file::packed::RegionKey;
use crate::file::{self, Domain, Kind, Range, Storage};
use crate::import::index::items::Members;
use crate::{StoreError, limits};

/// An empty member map certifies coverage. A missing entry does not.
/// Pending marks a change in key membership that needs the parent keys at drain.
#[derive(Default, Decode, Encode)]
pub(crate) struct Block(pub BTreeMap<Entry, Rows>);

mod group;
pub(crate) use group::Rows;

const MASK: u32 = limits::SEGMENT_BLOCKS - 1;

pub(crate) fn offset(block: u32) -> u8 {
    u8::try_from(block & MASK).expect("a generation offset fits in one byte")
}

pub(crate) fn block(version: u32, offset: u8) -> Result<u32, StoreError> {
    let block = (version & !MASK) | u32::from(offset);
    if u32::from(offset) > MASK || block < version {
        return Err(StoreError::MalformedRecord);
    }
    Ok(block)
}

pub(crate) const fn anchor(first: u32, block: u32) -> u32 {
    let aligned = block & !MASK;
    if first > aligned { first } else { aligned }
}

/// The last block of the group that `version` starts in.
pub(crate) const fn last(version: u32) -> u32 {
    version | MASK
}

/// The member and the versions meeting the requested blocks in this region.
pub(crate) fn bounds(
    member: &[u8],
    blocks: &RangeInclusive<u32>,
    region: Domain,
) -> (Vec<u8>, RangeInclusive<u32>) {
    let low_version = anchor(region.first, *blocks.start());
    let high_version = anchor(region.first, region.last.min(*blocks.end()));
    (Vec::from(member), low_version..=high_version)
}

pub(crate) struct Batch(BTreeMap<RegionKey, (Domain, Vec<file::Row>)>);

impl Batch {
    pub(crate) fn try_new<
        'block,
        I: Iterator<Item = (u32, &'block Block)>,
        F: FnMut(u32, &Entry) -> Result<Option<(Members, Members)>, StoreError>,
    >(
        blocks: I,
        mut boundary: F,
    ) -> Result<Self, StoreError> {
        let mut entries = BTreeMap::new();
        let mut regions = BTreeMap::new();
        for (block, rows) in blocks {
            for (entry, group) in &rows.0 {
                let Some(members) = collect(group, entry, block, &mut boundary, &mut regions)?
                else {
                    continue;
                };
                entries.entry(entry).or_insert(Vec::new()).push((block, members));
            }
        }
        for (entry, sources) in entries {
            for run in sources.chunk_by(|previous, next| previous.0.checked_add(1) == Some(next.0))
            {
                let first = run.first().expect("a run is nonempty").0;
                let last = run.last().expect("a run is nonempty").0;
                let kind = Kind::Storage(Storage::Changes(entry.clone()));
                let key = RegionKey::of(&kind, &Range::Changes(first..=last));
                let rows = versions(
                    run.iter().map(|(number, members)| (*number, members.as_ref())),
                    first,
                )?;
                let _ = regions.insert(key, (Domain { first, last }, rows));
            }
        }
        Ok(Self(regions))
    }

    pub(crate) fn regions(&self) -> impl Iterator<Item = (&RegionKey, Domain, &[file::Row])> {
        self.0.iter().map(|(key, (domain, rows))| (key, *domain, rows.as_slice()))
    }
}

fn collect<'block, F: FnMut(u32, &Entry) -> Result<Option<(Members, Members)>, StoreError>>(
    group: &'block Rows,
    entry: &Entry,
    block: u32,
    boundary: &mut F,
    regions: &mut BTreeMap<RegionKey, (Domain, Vec<file::Row>)>,
) -> Result<Option<Cow<'block, Members>>, StoreError> {
    if let Rows::Ready(members) = group {
        return Ok(Some(Cow::Borrowed(members)));
    }
    let Some((changes, snapshot)) = boundary(block, entry)? else { return Ok(None) };
    let kind = Kind::Storage(Storage::Snapshot(entry.clone()));
    let range = Range::Snapshot(block);
    let key = RegionKey::of(&kind, &range);
    let mut rows = Vec::with_capacity(snapshot.len());
    for (member, items) in snapshot {
        let value = StorageBytes::inline(items.as_slice());
        rows.push(file::raw::storage(&member, block, Some(value), usize::MAX)?);
    }
    let _ = regions.insert(key, (file::domain(&kind, &range), rows));
    Ok(Some(Cow::Owned(changes)))
}

fn versions<'block, I: Iterator<Item = (u32, &'block Members)>>(
    run: I,
    first: u32,
) -> Result<Vec<file::Row>, StoreError> {
    let mut versions = BTreeMap::new();
    for (block, members) in run {
        for (member, items) in members {
            versions
                .entry((member, anchor(first, block)))
                .or_insert(Vec::new())
                .extend_from_slice(items);
        }
    }
    let mut rows = Vec::with_capacity(versions.len());
    for ((member, version), items) in versions {
        let value = StorageBytes::inline(items.as_slice());
        rows.push(file::raw::storage(member, version, Some(value), usize::MAX)?);
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_refuses_out_of_range_offset_near_u32_max() {
        let base = !MASK;
        assert_eq!(block(base, u8::try_from(MASK).unwrap()).unwrap(), u32::MAX);
        assert!(matches!(
            block(base, u8::try_from(limits::SEGMENT_BLOCKS).unwrap()),
            Err(StoreError::MalformedRecord)
        ));
        assert!(matches!(block(base + 1, 0), Err(StoreError::MalformedRecord)));
    }
}
