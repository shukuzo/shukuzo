//! The key index of an unapplied file range: where each key's versions are in the range's kept
//! segments, so a read names the one segment holding its version.

use core::ops::{Bound, RangeInclusive};
use std::collections::{BTreeMap, btree_map};

use rpds::{RedBlackTreeMapSync, VectorSync};
use shukuzo_core::merkle::Entry;
use sp_core::H256;

use crate::StoreError;
use crate::file::raw::paged;
use crate::file::{Kind, Range, Storage};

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
pub(crate) type Indexes = BTreeMap<u32, Index>;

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
            Some(held) => held.push_back_mut(place),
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
        // A segment's key holds its versions in one array or inline; a range's changes file
        // may hold one array per segment beside its inline run, which its entry names.
        let mut found =
            inline.map(|(first, last)| KeyLocation { segment, first, last, at, array: None });
        for (array, first, last) in arrays {
            match &mut found {
                Some(held) => {
                    held.first = held.first.min(first);
                    held.last = held.last.max(last);
                    held.array = None;
                }
                None => found = Some(KeyLocation { segment, first, last, at, array: Some(array) }),
            }
        }
        let found = found.ok_or(StoreError::MissingVersion { block: segment })?;
        place(run.key(), found);
    }
    Ok(())
}

/// Whether a range of `indexes` holds a version of `key` in `entry` at or before `block`: a
/// version the flat rows, which hold the state after the ranges before them, do not.
pub(crate) fn holds(indexes: &Indexes, entry: &Entry, key: &[u8], block: u32) -> bool {
    indexes
        .iter()
        .rev()
        .filter(|(first, _)| **first <= block)
        .any(|(_, index)| index.place(entry, key, block).is_some())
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
    let first = *blocks.start() / blocks_per_file * blocks_per_file;
    let mut index = match indexes.remove(&first) {
        Some(held) => held,
        None => Index::of(*blocks.start(), blocks_per_file),
    };
    index.extend(entry, blocks, keys)?;
    let _ = indexes.insert(index.blocks.0, index);
    Ok(())
}

/// The index of the file range holding `block`, if that range's segments are indexed.
pub(crate) fn covering(indexes: &Indexes, block: u32) -> Option<&Index> {
    indexes
        .iter()
        .rev()
        .find(|(first, _)| **first <= block)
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
        let _ = indexes.remove(&index.blocks.0);
    } else {
        let _ = indexes.insert(index.blocks.0, index);
    }
}

/// A segment or a changes file still ahead of the applied state needs an index.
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
    let mut gathered = BTreeMap::<(u32, &Entry), Vec<(Box<[u8]>, KeyLocation)>>::new();
    let mut ranges = BTreeMap::<u32, Index>::new();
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
    Ok(ranges)
}

#[cfg(test)]
mod tests {
    use crate::state::index::{KeyLocation, latest};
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

    /// Indexing a closed range's Keys covers inline-only, single-array, multi-array and mixed
    /// runs in key order, keeps direct array addressing only for a sole array with no inline
    /// versions, reads no array page and adds no heap allocation beyond the run walk.
    #[test]
    fn each_place_indexes_inline_array_and_mixed_runs_without_reading_arrays() {
        let mut history = crate::store::drain::tests::History::new(64, Vec::new());
        let keys = [0u8, 1, 2, 3, 4].map(|tag| [[0x99; 32].as_slice(), &[tag]].concat());
        for number in 64u32..128 {
            let offset = number - 64;
            let value = Some(number.to_le_bytes().repeat(4));
            let present = [
                offset == 5 || offset == 40,
                (0..16).contains(&offset),
                (0..16).contains(&offset) || (40..56).contains(&offset),
                offset == 2 || (40..56).contains(&offset),
                (0..16).contains(&offset) || offset == 60,
            ];
            let main = keys
                .iter()
                .zip(present)
                .filter_map(
                    |(key, write)| {
                        if write { Some((key.clone(), value.clone())) } else { None }
                    },
                )
                .collect();
            let _ = history.commit(main, Vec::new());
            if (number + 1).is_multiple_of(32) {
                crate::store::tests::drain(&history.store);
            }
        }
        history.store.close_all().unwrap();
        let entry = shukuzo_core::merkle::Entry::Main(
            shukuzo_core::merkle::Entry::of(&keys[0]).into_owned(),
        );
        let kind = crate::file::Kind::Storage(crate::file::Storage::Changes(entry));
        let published = history.store.core().published.load_full();
        let (_, kept) = published.published.catalogue.range(&kind, 64..=127).next().unwrap();
        assert_eq!(kept.record().range, crate::file::Range::Changes(64..=127));
        let chain = history.store.chain().genesis_hash();
        let mut pages = kept.held(&chain, &kind).into_sized().unwrap();
        let mut shapes = Vec::new();
        let mut runs = pages.runs(&core::ops::Bound::Unbounded);
        while let Some(run) = runs.next().unwrap() {
            let (arrays, inline) = run.places();
            shapes.push((run.at(), arrays.collect::<Vec<_>>(), inline));
        }
        assert_eq!(
            shapes.iter().map(|(_, arrays, inline)| (arrays.len(), *inline)).collect::<Vec<_>>(),
            [
                (0, Some((69, 104))),
                (1, None),
                (2, None),
                (1, Some((66, 66))),
                (1, Some((124, 124))),
            ]
        );
        crate::probe::tests::clear(crate::probe::Site::ArrayIndexParsed);
        crate::probe::tests::clear(crate::probe::Site::KeyVersionWalked);
        let mut pages = kept.held(&chain, &kind).into_sized().unwrap();
        let mut indexed = Vec::new();
        crate::state::index::each_place(&(64..=127), &mut pages, |key, found| {
            indexed.push((key.to_vec(), found));
        })
        .unwrap();
        let loc = |index: usize, first, last, array| {
            let at = shapes[index].0;
            (keys[index].clone(), KeyLocation { segment: 64, first, last, at, array })
        };
        assert_eq!(
            indexed,
            [
                loc(0, 69, 104, None),
                loc(1, 64, 79, Some(shapes[1].1[0].0)),
                loc(2, 64, 119, None),
                loc(3, 66, 119, None),
                loc(4, 64, 124, None),
            ]
        );
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::ArrayIndexParsed), 0);
        assert_eq!(crate::probe::tests::counted(crate::probe::Site::KeyVersionWalked), 0);
        let mut pages = kept.held(&chain, &kind).into_sized().unwrap();
        let ((), raw_bytes) = crate::tests::allocated_bytes(|| {
            let mut runs = pages.runs(&core::ops::Bound::Unbounded);
            while let Some(run) = runs.next().unwrap() {
                let (arrays, inline) = run.places();
                let _ = core::hint::black_box((run.key(), run.at(), arrays.count(), inline));
            }
        });
        let raw_calls = crate::tests::calls();
        let mut pages = kept.held(&chain, &kind).into_sized().unwrap();
        let ((), place_bytes) = crate::tests::allocated_bytes(|| {
            crate::state::index::each_place(&(64..=127), &mut pages, |key, found| {
                let _ = core::hint::black_box((key, found));
            })
            .unwrap();
        });
        let place_calls = crate::tests::calls();
        assert_eq!((place_calls, place_bytes), (raw_calls, raw_bytes));
    }
}
