//! The key index of an unapplied file range: where each key's versions are in the range's kept
//! segments, so a read names the one segment holding its version.

use core::ops::{Bound, RangeInclusive};
use std::collections::btree_map;

use rpds::{RedBlackTreeMapSync, VectorSync};
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;
use crate::file::raw::paged;
use crate::file::{Kind, Range, Storage};
use crate::import::Direction;

/// One key's versions in one kept changes file: a segment's array, or the key's entry, whose
/// inline run and arrays walks read through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyLocation {
    /// The segment's first block, its catalogue position.
    pub segment: u32,
    /// The first and last block of the versions.
    pub first: u32,
    pub last: u32,
    /// The key's entry in the segment's Keys, which walks read every version through.
    pub at: paged::At,
    /// The array holding the versions, which a point reads without the entry.
    pub array: Option<paged::Place>,
}

/// One entry's keys and their places in segment order.
pub(crate) type KeyIndex = RedBlackTreeMapSync<Box<[u8]>, VectorSync<KeyLocation>>;

/// The key index of one file range's kept segments, shared structurally by every publication
/// that holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Index {
    blocks: (u32, u32),
    /// The last block of the newest kept file, which no place passes; none before the first.
    last: Option<u32>,
    entries: RedBlackTreeMapSync<Entry, KeyIndex>,
}

/// The indexes of the unapplied file ranges, by first block.
pub(crate) type Indexes = crate::store::tree::Map<u32, Index>;

impl Index {
    /// The empty index of the file range holding `block`.
    pub(crate) fn of(block: u32, blocks_per_file: u32) -> Self {
        let first = block / blocks_per_file * blocks_per_file;
        Self {
            blocks: (first, first.saturating_add(blocks_per_file - 1)),
            last: None,
            entries: RedBlackTreeMapSync::new_sync(),
        }
    }

    /// The range's first and last block.
    pub(crate) fn blocks(&self) -> (u32, u32) {
        self.blocks
    }

    /// The last block of the newest kept file, if the range holds one: a read bounded at or
    /// after it finds no version here.
    pub(crate) fn last(&self) -> Option<u32> {
        self.last
    }

    /// Adds every key of `entry`'s region in the kept changes file of `blocks`, from its Keys
    /// entries alone: no array page is read.
    pub(crate) fn extend(
        &mut self,
        entry: &Entry,
        blocks: &RangeInclusive<u32>,
        keys: &mut paged::Pages<'_>,
    ) -> Result<(), StoreError> {
        // reason: taken out of the index, the map is owned alone unless a publication shares it,
        // so each insert changes it in place rather than copying the path it shares.
        let mut map = match self.entries.get(entry) {
            Some(map) => map.clone(),
            None => KeyIndex::new_sync(),
        };
        let _ = self.entries.remove_mut(entry);
        each_place(blocks, keys, |key, place| match map.get_mut(key) {
            Some(held) => placed(held, &place),
            None => map.insert_mut(Box::<[u8]>::from(key), VectorSync::new_sync().push_back(place)),
        })?;
        self.entries.insert_mut(entry.clone(), map);
        self.last = self.last.max(Some(*blocks.end()));
        Ok(())
    }

    /// Each entry with its keys, in entry order.
    pub(crate) fn entries(&self) -> impl Iterator<Item = (&Entry, &KeyIndex)> {
        self.entries.iter()
    }

    /// `entry`'s keys.
    pub(crate) fn keys(&self, entry: &Entry) -> Option<&KeyIndex> {
        self.entries.get(entry)
    }

    /// The place of `key`'s latest version at or before `block`: the greatest place whose first
    /// block is at or before it, whose versions all precede any later place's.
    pub(crate) fn place(&self, entry: &Entry, key: &[u8], block: u32) -> Option<&KeyLocation> {
        latest(self.entries.get(entry)?.get(key)?, block)
    }
}

/// Calls `place` with each key of the kept changes file of `blocks`, read from its Keys entries
/// alone, and the key's place in it: no array page is read.
fn each_place(
    blocks: &RangeInclusive<u32>,
    keys: &mut paged::Pages<'_>,
    mut place: impl FnMut(&[u8], KeyLocation),
) -> Result<(), StoreError> {
    let segment = *blocks.start();
    let mut runs = keys.runs(&Bound::Unbounded);
    while let Some(run) = runs.next()? {
        let at = run.at();
        let (arrays, inline) = run.places();
        let arrays: Vec<_> = arrays.collect();
        // A segment's key holds its versions in one array or inline; a range's changes file
        // may hold one array per segment beside its inline run, which its entry names.
        let found = match (arrays.as_slice(), inline) {
            ([(array, first, last)], None) => {
                KeyLocation { segment, first: *first, last: *last, at, array: Some(*array) }
            }
            (arrays, inline) => {
                let spans = arrays.iter().map(|(_, first, last)| (*first, *last)).chain(inline);
                let mut span: Option<(u32, u32)> = None;
                for (from, to) in spans {
                    span = Some(match span {
                        Some((first, last)) => (first.min(from), last.max(to)),
                        None => (from, to),
                    });
                }
                let Some((first, last)) = span else {
                    return Err(StoreError::MissingVersion { block: segment });
                };
                KeyLocation { segment, first, last, at, array: None }
            }
        };
        place(run.key(), found);
    }
    Ok(())
}

/// Whether a range of `indexes` holds a version of `key` in `entry` at or before `block`: a
/// version the flat rows, which hold the state after the ranges before them, do not.
pub(crate) fn holds(indexes: &Indexes, entry: &Entry, key: &[u8], block: u32) -> bool {
    let mut upper = Some(block);
    while let Some(ceiling) = upper {
        let Some((&first, index)) = indexes.nearest(&(..=ceiling), Direction::Reverse) else {
            return false;
        };
        if index.place(entry, key, block).is_some() {
            return true;
        }
        upper = first.checked_sub(1);
    }
    false
}

/// Adds `place` to `held` in first-block order, which `latest` searches: an execution's range
/// file joins after the segments of its range that it does not replace.
fn placed(held: &mut VectorSync<KeyLocation>, place: &KeyLocation) {
    if held.last().is_some_and(|last| last.first > place.first) {
        let mut ordered: Vec<_> = held.iter().copied().collect();
        let at = ordered.partition_point(|earlier| earlier.first <= place.first);
        #[expect(clippy::disallowed_methods, reason = "a partition point is at most the length")]
        ordered.insert(at, *place);
        *held = ordered.into_iter().collect();
    } else {
        held.push_back_mut(*place);
    }
}

/// The greatest of `places` whose first block is at or before `block`.
pub(crate) fn latest(places: &VectorSync<KeyLocation>, block: u32) -> Option<&KeyLocation> {
    let (mut low, mut high) = (0, places.len());
    while low < high {
        let middle = low + (high - low) / 2;
        // reason: middle is below the vector's length.
        if places.get(middle).expect("the middle is below the length").first <= block {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    places.get(low.checked_sub(1)?)
}

/// Adds the kept segment of `blocks` to the index of its file range in `indexes`.
pub(crate) fn extend(
    indexes: &mut Indexes,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    keys: &mut paged::Pages<'_>,
    blocks_per_file: u32,
) -> Result<(), StoreError> {
    let mut index = Index::of(*blocks.start(), blocks_per_file);
    if let Some(held) = indexes.get(&index.blocks.0) {
        index = held.clone();
    }
    // reason: taken out of `indexes`, the index is owned alone unless a publication shares it.
    let _ = indexes.remove_mut(&index.blocks.0);
    index.extend(entry, blocks, keys)?;
    indexes.insert_mut(index.blocks.0, index);
    Ok(())
}

/// The index of the file range holding `block`, if that range's segments are indexed.
pub(crate) fn covering(indexes: &Indexes, block: u32) -> Option<&Index> {
    indexes
        .nearest(&(..=block), Direction::Reverse)
        .map(|(_, index)| index)
        .filter(|index| index.blocks.1 >= block)
}

/// Drops the places of `entry` in the kept file at `position`, which the catalogue no longer
/// holds, from the index of the file range holding it; an index left without places leaves.
pub(crate) fn forget(indexes: &mut Indexes, entry: &Entry, position: u32) {
    let Some(index) = covering(indexes, position) else { return };
    let mut index = index.clone();
    let Some(keys) = index.entries.get(entry) else { return };
    let mut kept = keys.clone();
    for (key, places) in keys.iter() {
        if places.iter().all(|place| place.segment != position) {
            continue;
        }
        let mut held = VectorSync::new_sync();
        for place in places.iter().filter(|place| place.segment != position) {
            held.push_back_mut(*place);
        }
        if held.is_empty() {
            let _ = kept.remove_mut(key);
        } else {
            kept.insert_mut(key.clone(), held);
        }
    }
    if kept.is_empty() {
        let _ = index.entries.remove_mut(entry);
    } else {
        index.entries.insert_mut(entry.clone(), kept);
    }
    if index.entries.is_empty() {
        let _ = indexes.remove_mut(&index.blocks.0);
    } else {
        indexes.insert_mut(index.blocks.0, index);
    }
}

/// Whether a kept changes file of `range` holds versions of an unapplied file range, which its
/// range's key index names: a segment, or a changes file of a range after `applied` that an
/// execution recorded before the range's close applied it.
pub(crate) fn indexed(range: &Range, applied: u32) -> bool {
    match range {
        Range::Segment(_) => true,
        Range::Changes(blocks) => *blocks.end() > applied,
        Range::Snapshot(_) => false,
    }
}

/// The indexes of `catalogue`'s file ranges after `applied`, from the Keys of each kept file
/// holding their versions, as the records that kept them built them: each range's places of an
/// entry gathered in catalogue order, sorted by key once, and each key's places, in first-block
/// order, inserted once.
pub(crate) fn rebuild(
    catalogue: &crate::store::Catalogue,
    chain: &H256,
    blocks_per_file: u32,
    applied: u32,
) -> Result<Indexes, StoreError> {
    let mut gathered =
        std::collections::BTreeMap::<(u32, &Entry), Vec<(Box<[u8]>, KeyLocation)>>::new();
    let mut ranges = std::collections::BTreeMap::<u32, Index>::new();
    for ((kind, _), kept) in catalogue.iter() {
        let Kind::Storage(Storage::Changes(entry)) = kind else { continue };
        if !matches!(entry, Entry::Main(_) | Entry::Child(_)) {
            continue;
        }
        let range = &kept.record().range;
        if !indexed(range, applied) {
            continue;
        }
        let blocks = range.blocks();
        let index = match ranges.entry(*blocks.start() / blocks_per_file * blocks_per_file) {
            btree_map::Entry::Occupied(held) => held.into_mut(),
            btree_map::Entry::Vacant(vacant) => {
                vacant.insert(Index::of(*blocks.start(), blocks_per_file))
            }
        };
        index.last = index.last.max(Some(*blocks.end()));
        let pin = kept.held(chain, kind);
        let mut keys = pin.into_sized()?;
        let places = gathered.entry((index.blocks.0, entry)).or_insert(Vec::new());
        each_place(&blocks, &mut keys, |key, place| places.push((Box::<[u8]>::from(key), place)))?;
    }
    for ((first, entry), mut places) in gathered {
        #[expect(
            clippy::disallowed_methods,
            reason = "the sort is stable, so a key's places of one first block keep catalogue order"
        )]
        places.sort_by(|(left, at), (right, to)| left.cmp(right).then(at.first.cmp(&to.first)));
        let mut map = KeyIndex::new_sync();
        for group in places.chunk_by_mut(|(left, _), (right, _)| left == right) {
            let held = group.iter().map(|(_, place)| *place).collect();
            let (head, rest) = group.split_first_mut().expect("a chunk holds a place");
            map.insert_mut(core::mem::take(&mut head.0), held);
            for (key, _) in rest {
                drop(core::mem::take(key));
            }
            crate::probe::count(
                crate::probe::Site::ProcessedKeyBytes,
                group.iter().map(|(key, _)| key.len()).sum(),
            );
        }
        // reason: every gathered range has its index.
        let index = ranges.get_mut(&first).expect("a gathered range's index");
        index.entries.insert_mut(entry.clone(), map);
    }
    Ok(ranges.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use crate::state::index::{KeyLocation, latest, placed};
    use rpds::VectorSync;

    #[test]
    fn rebuilt_groups_release_processed_duplicate_keys() {
        let mut history = crate::store::drain::tests::History::new(64, Vec::new());
        let keys = (0..3u8)
            .map(|index| [[0x88; 32].as_slice(), &[index; 128]].concat())
            .collect::<Vec<_>>();
        for number in 64u32..128 {
            let _ = history.commit(
                keys.iter().map(|key| (key.clone(), Some(number.to_le_bytes().to_vec()))).collect(),
                Vec::new(),
            );
            if (number + 1).is_multiple_of(32) {
                crate::store::tests::drain(&history.store);
            }
        }
        let published = history.store.core().published.load_full();
        crate::probe::tests::clear(crate::probe::Site::ProcessedKeyBytes);
        let rebuilt = crate::state::index::rebuild(
            &published.published.catalogue,
            &history.store.chain().genesis_hash(),
            history.store.chain().blocks_per_file(),
            published.published.view.applied,
        )
        .unwrap();
        assert_eq!(rebuilt, published.published.indexes);
        assert_eq!(
            crate::probe::tests::counted(crate::probe::Site::ProcessedKeyBytes),
            0,
            "processed groups retain duplicate key bytes"
        );
    }

    fn place(first: u32, last: u32) -> KeyLocation {
        KeyLocation {
            segment: first / 32 * 32,
            first,
            last,
            at: crate::file::raw::paged::At { page: 0, run: 0 },
            array: None,
        }
    }

    /// The greatest place starting at or before a block holds its latest version, whether the
    /// block falls inside a place or between two.
    #[test]
    fn latest_place_starts_at_or_before_the_block() {
        let places =
            [place(10, 20), place(40, 45), place(70, 90)].into_iter().collect::<VectorSync<_>>();
        assert_eq!(latest(&places, 9), None);
        assert_eq!(latest(&places, 10), Some(&place(10, 20)));
        assert_eq!(latest(&places, 35), Some(&place(10, 20)));
        assert_eq!(latest(&places, 40), Some(&place(40, 45)));
        assert_eq!(latest(&places, 1000), Some(&place(70, 90)));
    }

    /// An executed range file's place joins a key's places in first-block order after a later
    /// segment it does not replace, so the latest place at the range's end is the later one.
    #[test]
    fn execution_place_joins_in_first_block_order() {
        let mut joined = VectorSync::new_sync().push_back(place(180, 180));
        placed(&mut joined, &place(140, 140));
        assert_eq!(joined.iter().copied().collect::<Vec<_>>(), [place(140, 140), place(180, 180)]);
        assert_eq!(latest(&joined, 191), Some(&place(180, 180)));
        assert_eq!(latest(&joined, 170), Some(&place(140, 140)));
    }
}
