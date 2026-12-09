//! The immutable native file rows of one publication.

use core::cmp::Ordering;
use core::ops::{RangeBounds, RangeFull, RangeInclusive};
use std::sync::Arc;

use shukuzo_core::merkle::{Entry, Key};

use crate::file::{self, Kind, Storage};
use crate::import::Direction;
use crate::pin::{Kept, RangeFile};
use crate::store::blockchain::HASH_LEN;
use crate::store::tree::{self, Map};

enum FileRow {
    File(Kept),
    Changes(Arc<RangeFile>),
}

impl FileRow {
    fn kept(&self) -> &Kept {
        match self {
            Self::File(kept) => kept,
            Self::Changes(file) => file.row().1,
        }
    }
}

/// Each native file row belongs to either the public or the replay partition. Replay readers can
/// see both partitions in catalogue order, but a public capture has no owner of a replay row.
#[derive(Clone)]
pub(crate) struct Catalogue {
    public: Map<(Kind, u32), FileRow>,
    replay: Map<(Kind, u32), FileRow>,
    per_file: u32,
}

impl Default for Catalogue {
    fn default() -> Self {
        Self::new_sync()
    }
}

impl Catalogue {
    pub(crate) const fn new_sync() -> Self {
        Self { public: Map::new_sync(), replay: Map::new_sync(), per_file: 1 }
    }

    pub(crate) fn row(&self, key: &(Kind, u32)) -> Option<(&(Kind, u32), &Kept)> {
        self.public.row(key).or_else(|| self.replay.row(key)).map(|(key, row)| (key, row.kept()))
    }

    pub(crate) fn changes(&self, key: &(Kind, u32)) -> Option<&Arc<RangeFile>> {
        let row = self.public.get(key).or_else(|| self.replay.get(key))?;
        match row {
            FileRow::Changes(file) => Some(file),
            FileRow::File(_) => None,
        }
    }

    pub(crate) fn get(&self, key: &(Kind, u32)) -> Option<&Kept> {
        self.row(key).map(|(_, row)| row)
    }

    pub(crate) fn first(&self) -> Option<(&(Kind, u32), &Kept)> {
        self.nearest(&.., Direction::Forward)
    }

    pub(crate) fn insert_mut(&mut self, key: (Kind, u32), kept: Kept) {
        self.per_file = kept.blocks_per_file();
        let blocks = file::domain(&key.0, &kept.record().range);
        let previous = self.replay.get(&key);
        let private = previous.is_some_and(|row| row.kept().record().file == kept.record().file);
        let row = if matches!(key.0, Kind::Storage(Storage::Changes(_))) {
            FileRow::Changes(Arc::new(RangeFile::new(key.clone(), kept)))
        } else {
            FileRow::File(kept)
        };
        if private {
            self.replay.insert_spanning(key, row, blocks);
        } else {
            if previous.is_some() {
                let _ = self.replay.remove_mut(&key);
            }
            self.public.insert_spanning(key, row, blocks);
        }
    }

    pub(crate) fn remove_mut(&mut self, key: &(Kind, u32)) -> bool {
        self.public.remove_mut(key) || self.replay.remove_mut(key)
    }

    pub(crate) fn retire(&mut self, key: &(Kind, u32), hash: &[u8; HASH_LEN]) {
        if self
            .public
            .get(key)
            .is_some_and(|row| row.kept().record().file.hash().as_fixed_bytes() == hash)
        {
            self.public.move_to(key, &mut self.replay);
        }
    }

    /// Whether `row` is the identity the replay partition holds at `key`.
    pub(crate) fn replays(&self, key: &(Kind, u32), row: &Kept) -> bool {
        self.replay
            .get(key)
            .is_some_and(|replay| replay.kept().record().file.hash() == row.record().file.hash())
    }

    pub(crate) fn slice_bytes(&self) -> Result<usize, crate::StoreError> {
        self.public
            .slice_bytes()?
            .checked_add(self.replay.slice_bytes()?)
            .ok_or(crate::StoreError::SizeOverflow)
    }

    pub(crate) fn first_public<R: RangeBounds<(Kind, u32)>>(
        &self,
        bounds: R,
    ) -> Option<(&(Kind, u32), &Kept)> {
        self.public.nearest(&bounds, Direction::Forward).map(|(key, row)| (key, row.kept()))
    }

    pub(crate) fn last_public<R: RangeBounds<(Kind, u32)>>(
        &self,
        bounds: R,
    ) -> Option<(&(Kind, u32), &Kept)> {
        self.public.nearest(&bounds, Direction::Reverse).map(|(key, row)| (key, row.kept()))
    }

    pub(crate) fn nearest<R: RangeBounds<(Kind, u32)>>(
        &self,
        bounds: &R,
        direction: Direction,
    ) -> Option<(&(Kind, u32), &Kept)> {
        let public = self.public.nearest(bounds, direction);
        let replay = self.replay.nearest(bounds, direction);
        let (key, record) = match (public, replay) {
            (Some(public), Some(replay)) => {
                if (public.0 < replay.0) != (direction == Direction::Reverse) {
                    public
                } else {
                    replay
                }
            }
            (None, row) | (row, None) => row?,
        };
        Some((key, record.kept()))
    }

    pub(crate) fn iter(&self) -> Rows<'_, RangeFull> {
        self.range(..)
    }

    pub(crate) fn range<R: RangeBounds<(Kind, u32)> + Clone>(&self, bounds: R) -> Rows<'_, R> {
        Rows { files: self.rows(bounds) }
    }

    fn rows<R: RangeBounds<(Kind, u32)> + Clone>(&self, bounds: R) -> NativeRows<'_, R> {
        let replay =
            if !self.replay.is_empty() { Some(self.replay.range(bounds.clone())) } else { None };
        NativeRows { public: self.public.range(bounds), replay, ahead: None, behind: None }
    }

    pub(crate) fn sources<'map, 'entry>(
        &'map self,
        entry: &'entry Entry,
        ranges: RangeInclusive<u32>,
    ) -> Sources<'map, 'entry> {
        let first = ranges.start().saturating_mul(self.per_file);
        let end = ranges.end().saturating_mul(self.per_file).saturating_add(self.per_file - 1);
        Sources { catalogue: self, entry, first, end, done: false }
    }

    pub(crate) fn last_block(&self, kind: &Kind, through: u32) -> Option<u32> {
        let keys = (kind.clone(), 0)..=(kind.clone(), through);
        self.public.last_block(&keys).max(self.replay.last_block(&keys))
    }

    pub(crate) fn source(
        &self,
        kind: &Kind,
        blocks: &RangeInclusive<u32>,
        direction: Direction,
    ) -> Option<&Kept> {
        if blocks.is_empty() {
            return None;
        }
        let blocks = match direction {
            Direction::Forward => blocks.clone(),
            Direction::Reverse => {
                let nearest = self.last_block(kind, *blocks.end())?.min(*blocks.end());
                if nearest < *blocks.start() {
                    return None;
                }
                nearest..=nearest
            }
        };
        let rows = (kind.clone(), 0)..=(kind.clone(), *blocks.end());
        self.public
            .overlap(&rows, &blocks)
            .into_iter()
            .chain(self.replay.overlap(&rows, &blocks))
            .min_by_key(|(key, _)| *key)
            .map(|(_, row)| row.kept())
    }

    /// Selects the public native domains for the storage inputs and Merkle reconstruction.
    pub(crate) fn history(&self, entries: Option<&[Entry]>, blocks: &RangeInclusive<u32>) -> Self {
        let public = match entries {
            Some(entries) => {
                let mut selected = Map::new_sync();
                let kinds: [fn(Entry) -> Storage; 2] = [Storage::Changes, Storage::Snapshot];
                for kind in kinds {
                    for entry in entries {
                        let kind = Kind::Storage(kind(entry.clone()));
                        selected.append(
                            self.public.select((kind.clone(), 0)..=(kind, u32::MAX), Some(blocks)),
                        );
                    }
                }
                let merkle = Kind::Chain(file::Chain::Merkle);
                selected.append(
                    self.public.select((merkle.clone(), 0)..=(merkle, u32::MAX), Some(blocks)),
                );
                selected
            }
            None => self.public.select(.., Some(blocks)),
        };
        Self { public, replay: Map::new_sync(), per_file: self.per_file }
    }

    /// Selects the block ranges of the given kinds. Merkle timestamp selection clips on the
    /// catalogue's first block, before the native domain's predecessor.
    pub(crate) fn blocks(&self, kinds: &[Kind], blocks: &RangeInclusive<u32>) -> Self {
        let mut public = Map::new_sync();
        let mut replay = Map::new_sync();
        for kind in kinds {
            let keys = (kind.clone(), 0)..=(kind.clone(), *blocks.end());
            public.append(self.public.select(keys.clone(), Some(blocks)));
            replay.append(self.replay.select(keys, Some(blocks)));
        }
        Self { public, replay, per_file: self.per_file }
    }
}

pub(crate) struct Sources<'map, 'entry> {
    catalogue: &'map Catalogue,
    entry: &'entry Entry,
    first: u32,
    end: u32,
    done: bool,
}

impl<'map> Sources<'map, '_> {
    fn relative(&self, key: &(Kind, u32)) -> Ordering {
        match key {
            (Kind::Storage(Storage::Changes(entry)), from) => {
                let order = match (entry, self.entry) {
                    (Entry::Main(Key::Prefix(held)), Entry::Main(Key::Prefix(wanted))) => {
                        held.cmp(wanted)
                    }
                    (held, wanted) => held.cmp(wanted),
                };
                order.then_with(|| tree::relative(from, &(self.first..=self.end)))
            }
            _ => Ordering::Greater,
        }
    }

    fn step(&mut self, direction: Direction) -> Option<&'map Arc<RangeFile>> {
        if self.done || self.first > self.end {
            return None;
        }
        let public =
            self.catalogue.public.nearest_with_remaining(|key| self.relative(key), direction);
        let replay = if self.catalogue.replay.is_empty() {
            None
        } else {
            self.catalogue.replay.nearest_with_remaining(|key| self.relative(key), direction)
        };
        let ((_, found), record, more) = match (public, replay) {
            (Some((public, row, _)), Some((replay, private, _))) => {
                if (public < replay) != (direction == Direction::Reverse) {
                    (public, row, true)
                } else {
                    (replay, private, true)
                }
            }
            (None, row) | (row, None) => row?,
        };
        let FileRow::Changes(file) = record else { unreachable!("the key selects changes") };
        if !more {
            self.done = true;
            return Some(file);
        }
        if direction == Direction::Reverse {
            if let Some(next) = found.checked_sub(1) {
                self.end = next;
            } else {
                self.done = true;
            }
        } else if let Some(next) = found.checked_add(1) {
            self.first = next;
        } else {
            self.done = true;
        }
        Some(file)
    }
}

impl<'map> Iterator for Sources<'map, '_> {
    type Item = &'map Arc<RangeFile>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step(Direction::Forward)
    }
}

impl DoubleEndedIterator for Sources<'_, '_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.step(Direction::Reverse)
    }
}

struct NativeRow<'map> {
    key: &'map (Kind, u32),
    record: &'map FileRow,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Visibility {
    Public,
    Replay,
}

struct NativeRows<'map, R> {
    public: tree::Iter<'map, (Kind, u32), FileRow, R>,
    replay: Option<tree::Iter<'map, (Kind, u32), FileRow, R>>,
    /// The rows pulled ahead for the next comparison. At most one partition waits at each end.
    ahead: Option<(Visibility, NativeRow<'map>)>,
    behind: Option<(Visibility, NativeRow<'map>)>,
}

impl<'map, R: RangeBounds<(Kind, u32)>> NativeRows<'map, R> {
    fn step(&mut self, direction: Direction) -> Option<NativeRow<'map>> {
        let rows = &mut self.public;
        let Some(replay) = &mut self.replay else { return next_row(rows, direction) };
        let (waiting, other) = if direction == Direction::Reverse {
            (&mut self.behind, &mut self.ahead)
        } else {
            (&mut self.ahead, &mut self.behind)
        };
        let public_row = candidate(rows, waiting, other, Visibility::Public, direction);
        let private = candidate(replay, waiting, other, Visibility::Replay, direction);
        match (public_row, private) {
            (Some(public), Some(private)) => {
                if (public.key < private.key) != (direction == Direction::Reverse) {
                    *waiting = Some((Visibility::Replay, private));
                    Some(public)
                } else {
                    *waiting = Some((Visibility::Public, public));
                    Some(private)
                }
            }
            (None, row) | (row, None) => row,
        }
    }
}

fn next_row<'map, R: RangeBounds<(Kind, u32)>>(
    rows: &mut tree::Iter<'map, (Kind, u32), FileRow, R>,
    direction: Direction,
) -> Option<NativeRow<'map>> {
    let (key, record) =
        if direction == Direction::Reverse { rows.next_back()? } else { rows.next()? };
    Some(NativeRow { key, record })
}

fn candidate<'map, R: RangeBounds<(Kind, u32)>>(
    rows: &mut tree::Iter<'map, (Kind, u32), FileRow, R>,
    waiting: &mut Option<(Visibility, NativeRow<'map>)>,
    other: &mut Option<(Visibility, NativeRow<'map>)>,
    visibility: Visibility,
    direction: Direction,
) -> Option<NativeRow<'map>> {
    if waiting.as_ref().is_some_and(|(held, _)| *held == visibility) {
        return waiting.take().map(|(_, row)| row);
    }
    if let Some(row) = next_row(rows, direction) {
        return Some(row);
    }
    if other.as_ref().is_some_and(|(held, _)| *held == visibility) {
        return other.take().map(|(_, row)| row);
    }
    None
}

impl<'map, R: RangeBounds<(Kind, u32)>> Iterator for NativeRows<'map, R> {
    type Item = NativeRow<'map>;

    fn next(&mut self) -> Option<Self::Item> {
        self.step(Direction::Forward)
    }
}

impl<R: RangeBounds<(Kind, u32)>> DoubleEndedIterator for NativeRows<'_, R> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.step(Direction::Reverse)
    }
}

pub(crate) struct Rows<'map, R> {
    files: NativeRows<'map, R>,
}

impl<'map, R: RangeBounds<(Kind, u32)>> Iterator for Rows<'map, R> {
    type Item = (&'map (Kind, u32), &'map Kept);

    fn next(&mut self) -> Option<Self::Item> {
        self.files.next().map(|row| (row.key, row.record.kept()))
    }
}

impl<R: RangeBounds<(Kind, u32)>> DoubleEndedIterator for Rows<'_, R> {
    fn next_back(&mut self) -> Option<Self::Item> {
        self.files.next_back().map(|row| (row.key, row.record.kept()))
    }
}

impl<'map> IntoIterator for &'map Catalogue {
    type Item = (&'map (Kind, u32), &'map Kept);
    type IntoIter = Rows<'map, RangeFull>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::Catalogue;
    use crate::file::Kind;
    use crate::pin::Kept;

    impl core::ops::Index<&(Kind, u32)> for Catalogue {
        type Output = Kept;

        fn index(&self, index: &(Kind, u32)) -> &Self::Output {
            self.get(index).expect("the test supplies a present row")
        }
    }

    impl Catalogue {
        pub(crate) fn size(&self) -> usize {
            self.public.size() + self.replay.size()
        }

        pub(crate) fn contains_key(&self, key: &(Kind, u32)) -> bool {
            self.get(key).is_some()
        }

        pub(crate) fn keys(&self) -> impl Iterator<Item = &(Kind, u32)> {
            self.iter().map(|(key, _)| key)
        }

        pub(crate) fn values(&self) -> impl Iterator<Item = &Kept> {
            self.iter().map(|(_, row)| row)
        }
    }
}
