//! The immutable native file rows of one publication.

use core::ops::{Bound, RangeBounds, RangeInclusive};
use std::collections::{BTreeMap, btree_map};
use std::sync::Arc;

use shukuzo_core::merkle::Entry;

use crate::StoreError;
use crate::file::{self, Domain, Kind, Storage};
use crate::import::Direction;
use crate::pin::{Kept, RangeFile};
use crate::store::blockchain::HASH_LEN;

#[derive(Clone)]
enum FileRow {
    File(Arc<Kept>),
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

#[derive(Clone)]
struct Row {
    key: (Kind, u32),
    blocks: Domain,
    reach: u32,
    file: FileRow,
}

impl Row {
    fn new(key: (Kind, u32), kept: Kept) -> Self {
        let blocks = file::domain(&key.0, &kept.record().range);
        let file = if matches!(key.0, Kind::Storage(Storage::Changes(_))) {
            FileRow::Changes(Arc::new(RangeFile::new(key.clone(), kept)))
        } else {
            FileRow::File(Arc::new(kept))
        };
        Self { key, blocks, reach: blocks.last, file }
    }

    fn kept(&self) -> &Kept {
        self.file.kept()
    }

    fn pair(&self) -> (&(Kind, u32), &Kept) {
        (&self.key, self.kept())
    }

    fn range_file(&self) -> &Arc<RangeFile> {
        let FileRow::Changes(file) = &self.file else { unreachable!("the key selects changes") };
        file
    }
}

/// One kind's rows in key order; each row's `reach` is the prefix maximum of `blocks.last` within
/// its partition.
#[derive(Clone, Default)]
struct Partitions {
    #[expect(
        clippy::rc_buffer,
        reason = "Arc::make_mut updates a touched kind's row vector in place when unshared"
    )]
    public: Option<Arc<Vec<Row>>>,
    #[expect(
        clippy::rc_buffer,
        reason = "Arc::make_mut updates a touched kind's row vector in place when unshared"
    )]
    replay: Option<Arc<Vec<Row>>>,
}

impl Partitions {
    fn is_empty(&self) -> bool {
        self.public.is_none() && self.replay.is_none()
    }

    fn public(&self) -> &[Row] {
        self.public.as_deref().map(Vec::as_slice).unwrap_or(&[])
    }

    fn replay(&self) -> &[Row] {
        self.replay.as_deref().map(Vec::as_slice).unwrap_or(&[])
    }
}

fn find(rows: &[Row], from: u32) -> Option<&Row> {
    let at = rows.binary_search_by_key(&from, |row| row.key.1).ok()?;
    rows.get(at)
}

fn keyed<'map, R: RangeBounds<u32>>(rows: &'map [Row], from: &R) -> &'map [Row] {
    let low = match from.start_bound() {
        Bound::Unbounded => 0,
        Bound::Included(&start) => rows.partition_point(|row| row.key.1 < start),
        Bound::Excluded(&start) => rows.partition_point(|row| row.key.1 <= start),
    };
    let high = match from.end_bound() {
        Bound::Unbounded => rows.len(),
        Bound::Included(&end) => rows.partition_point(|row| row.key.1 <= end),
        Bound::Excluded(&end) => rows.partition_point(|row| row.key.1 < end),
    };
    rows.get(low..high).unwrap_or(&[])
}

fn window<'map>(rows: &'map [Row], last_key: u32, blocks: &RangeInclusive<u32>) -> &'map [Row] {
    if blocks.is_empty() {
        return &[];
    }
    let (start, end) = (*blocks.start(), *blocks.end());
    let low = rows.partition_point(|row| row.reach < start);
    let high = rows.partition_point(|row| row.blocks.first <= end);
    let high = rows.get(..high).unwrap_or(&[]).partition_point(|row| row.key.1 <= last_key);
    rows.get(low..high).unwrap_or(&[])
}

fn refresh_reach(rows: &mut [Row]) {
    let mut best = 0_u32;
    for row in rows {
        best = best.max(row.blocks.last);
        row.reach = best;
    }
}

fn update_reach(rows: &mut [Row], from: usize) {
    let mut best =
        from.checked_sub(1).and_then(|before| rows.get(before)).map(|row| row.reach).unwrap_or(0);
    let Some(tail) = rows.get_mut(from..) else { return };
    for row in tail {
        best = best.max(row.blocks.last);
        if row.reach == best {
            break;
        }
        row.reach = best;
    }
}

#[expect(
    clippy::rc_buffer,
    reason = "select shares a whole partition vector by Arc::clone or copies the filtered subslice"
)]
fn select(
    source: Option<&Arc<Vec<Row>>>,
    last_key: u32,
    blocks: &RangeInclusive<u32>,
) -> Option<Arc<Vec<Row>>> {
    let source = source?;
    let candidates = window(source, last_key, blocks);
    if candidates.is_empty() {
        return None;
    }
    let start = *blocks.start();
    // reason: rows are in key order and a domain starts at its key or the block before, so `first`
    // never decreases; a row starting at or after `start` reaches it.
    if candidates.len() == source.len()
        && candidates
            .iter()
            .take_while(|row| row.blocks.first < start)
            .all(|row| row.blocks.last >= start)
    {
        return Some(Arc::clone(source));
    }
    let mut kept = Vec::with_capacity(candidates.len());
    kept.extend(candidates.iter().filter(|row| row.blocks.last >= start).cloned());
    if kept.is_empty() {
        return None;
    }
    refresh_reach(&mut kept);
    Some(Arc::new(kept))
}

#[expect(
    clippy::rc_buffer,
    reason = "build wraps each non-empty sorted partition vector in an Arc once"
)]
fn finalize_partition(mut partition: Vec<Row>) -> Option<Arc<Vec<Row>>> {
    if partition.is_empty() {
        return None;
    }
    partition.sort_unstable_by_key(|row| row.key.1);
    refresh_reach(&mut partition);
    partition.shrink_to_fit();
    Some(Arc::new(partition))
}

#[expect(
    clippy::rc_buffer,
    reason = "Arc::make_mut updates the partition vector in place when unshared"
)]
fn insert_into(slot: &mut Option<Arc<Vec<Row>>>, mut row: Row) {
    let Some(rows) = slot else {
        row.reach = row.blocks.last;
        *slot = Some(Arc::new(vec![row]));
        return;
    };
    let place = rows.binary_search_by_key(&row.key.1, |item| item.key.1);
    let target = Arc::make_mut(rows);
    let (Ok(at) | Err(at)) = place;
    let previous =
        at.checked_sub(1).and_then(|before| target.get(before)).map(|item| item.reach).unwrap_or(0);
    row.reach = previous.max(row.blocks.last);
    match place {
        Ok(_) => {
            let Some(existing) = target.get_mut(at) else { return };
            let unchanged = existing.reach == row.reach;
            *existing = row;
            if unchanged {
                return;
            }
        }
        Err(_) => {
            target.reserve_exact(1);
            #[expect(
                clippy::disallowed_methods,
                reason = "a binary search position is at most the length"
            )]
            target.insert(at, row);
        }
    }
    update_reach(target, at + 1);
}

#[expect(
    clippy::rc_buffer,
    reason = "Arc::make_mut updates the partition vector in place when unshared"
)]
fn remove_from(slot: &mut Option<Arc<Vec<Row>>>, from: u32) -> Option<Row> {
    let rows = slot.as_mut()?;
    let at = rows.binary_search_by_key(&from, |row| row.key.1).ok()?;
    let target = Arc::make_mut(rows);
    #[expect(clippy::disallowed_methods, reason = "the binary search found the row here")]
    let removed = target.remove(at);
    if target.is_empty() {
        *slot = None;
    } else {
        update_reach(target, at);
    }
    Some(removed)
}

fn select_public(
    selected: &mut BTreeMap<Kind, Partitions>,
    kind: &Kind,
    rows: Option<&Partitions>,
    blocks: &RangeInclusive<u32>,
) {
    if let Some(public) = rows.and_then(|rows| select(rows.public.as_ref(), u32::MAX, blocks)) {
        let _ = selected.insert(kind.clone(), Partitions { public: Some(public), replay: None });
    }
}

/// Each native file row belongs to either the public or the replay partition. Replay readers can
/// see both partitions in catalogue order, but a public capture has no owner of a replay row.
#[derive(Clone)]
pub(crate) struct Catalogue {
    kinds: Arc<BTreeMap<Kind, Partitions>>,
    per_file: u32,
}

impl Default for Catalogue {
    fn default() -> Self {
        Self::new_sync()
    }
}

impl Catalogue {
    pub(crate) fn new_sync() -> Self {
        Self { kinds: Arc::new(BTreeMap::new()), per_file: 1 }
    }

    /// Builds a catalogue from unordered rows, routing any row whose hash matches `replays` to
    /// the replay partition.
    pub(crate) fn build<I: IntoIterator<Item = ((Kind, u32), Kept)>>(
        rows: I,
        replays: &BTreeMap<(Kind, u32), [u8; HASH_LEN]>,
    ) -> Self {
        let mut grouped = BTreeMap::<Kind, (Vec<Row>, Vec<Row>)>::new();
        let mut per_file = 1_u32;
        for (key, kept) in rows {
            per_file = kept.blocks_per_file();
            let private = replays
                .get(&key)
                .is_some_and(|hash| kept.record().file.hash().as_fixed_bytes() == hash);
            let kind = key.0.clone();
            let row = Row::new(key, kept);
            let (public, replay) = grouped.entry(kind).or_insert((Vec::new(), Vec::new()));
            if private {
                replay.push(row);
            } else {
                public.push(row);
            }
        }
        let mut kinds = BTreeMap::new();
        for (kind, (public, replay)) in grouped {
            let partitions = Partitions {
                public: finalize_partition(public),
                replay: finalize_partition(replay),
            };
            if !partitions.is_empty() {
                let _ = kinds.insert(kind, partitions);
            }
        }
        Self { kinds: Arc::new(kinds), per_file }
    }

    fn found(&self, key: &(Kind, u32)) -> Option<&Row> {
        let rows = self.kinds.get(&key.0)?;
        find(rows.public(), key.1).or_else(|| find(rows.replay(), key.1))
    }

    pub(crate) fn row(&self, key: &(Kind, u32)) -> Option<(&(Kind, u32), &Kept)> {
        self.found(key).map(Row::pair)
    }

    pub(crate) fn changes(&self, key: &(Kind, u32)) -> Option<&Arc<RangeFile>> {
        match &self.found(key)?.file {
            FileRow::Changes(file) => Some(file),
            FileRow::File(_) => None,
        }
    }

    pub(crate) fn get(&self, key: &(Kind, u32)) -> Option<&Kept> {
        self.row(key).map(|(_, row)| row)
    }

    pub(crate) fn insert(&mut self, key: (Kind, u32), kept: Kept) {
        let (has_replay, private) = match self.kinds.get(&key.0) {
            Some(rows) => {
                let previous = find(rows.replay(), key.1);
                let private =
                    previous.is_some_and(|row| row.kept().record().file == kept.record().file);
                (previous.is_some(), private)
            }
            None => (false, false),
        };
        let per_file = kept.blocks_per_file();
        let kind = key.0.clone();
        let from = key.1;
        let row = Row::new(key, kept);
        let rows = Arc::make_mut(&mut self.kinds).entry(kind).or_insert(Partitions::default());
        if private {
            insert_into(&mut rows.replay, row);
        } else {
            if has_replay {
                let _ = remove_from(&mut rows.replay, from);
            }
            insert_into(&mut rows.public, row);
        }
        self.per_file = per_file;
    }

    pub(crate) fn remove_mut(&mut self, key: &(Kind, u32)) -> bool {
        if self.found(key).is_none() {
            return false;
        }
        let kinds = Arc::make_mut(&mut self.kinds);
        let Some(rows) = kinds.get_mut(&key.0) else { return false };
        let removed = remove_from(&mut rows.public, key.1).is_some()
            || remove_from(&mut rows.replay, key.1).is_some();
        if removed && rows.is_empty() {
            let _ = kinds.remove(&key.0);
        }
        removed
    }

    pub(crate) fn retire(&mut self, key: &(Kind, u32), hash: &[u8; HASH_LEN]) {
        let matches = self
            .kinds
            .get(&key.0)
            .and_then(|rows| find(rows.public(), key.1))
            .is_some_and(|found| found.kept().record().file.hash().as_fixed_bytes() == hash);
        if !matches {
            return;
        }
        let Some(rows) = Arc::make_mut(&mut self.kinds).get_mut(&key.0) else { return };
        if let Some(row) = remove_from(&mut rows.public, key.1) {
            insert_into(&mut rows.replay, row);
        }
    }

    /// Whether `row` is the identity the replay partition holds at `key`.
    pub(crate) fn replays(&self, key: &(Kind, u32), row: &Kept) -> bool {
        self.kinds
            .get(&key.0)
            .and_then(|rows| find(rows.replay(), key.1))
            .is_some_and(|replay| replay.kept().record().file.hash() == row.record().file.hash())
    }

    pub(crate) fn slice_bytes(&self) -> Result<usize, StoreError> {
        let mut bytes = self
            .kinds
            .len()
            .checked_mul(size_of::<(Kind, Partitions)>())
            .ok_or(StoreError::SizeOverflow)?;
        for rows in self.kinds.values() {
            for partition in [&rows.public, &rows.replay].into_iter().flatten() {
                if Arc::strong_count(partition) == 1 {
                    let owned = partition
                        .len()
                        .checked_mul(size_of::<Row>())
                        .ok_or(StoreError::SizeOverflow)?;
                    bytes = bytes.checked_add(owned).ok_or(StoreError::SizeOverflow)?;
                }
            }
        }
        Ok(bytes)
    }

    pub(crate) fn first_public<R: RangeBounds<u32>>(
        &self,
        kind: &Kind,
        from: R,
    ) -> Option<(&(Kind, u32), &Kept)> {
        let rows = self.kinds.get(kind)?;
        keyed(rows.public(), &from).first().map(Row::pair)
    }

    pub(crate) fn last_public<R: RangeBounds<u32>>(
        &self,
        kind: &Kind,
        from: R,
    ) -> Option<(&(Kind, u32), &Kept)> {
        let rows = self.kinds.get(kind)?;
        keyed(rows.public(), &from).last().map(Row::pair)
    }

    pub(crate) fn nearest<R: RangeBounds<u32>>(
        &self,
        kind: &Kind,
        from: R,
        direction: Direction,
    ) -> Option<(&(Kind, u32), &Kept)> {
        let mut rows = self.range(kind, from);
        match direction {
            Direction::Forward => rows.next(),
            Direction::Reverse => rows.next_back(),
        }
    }

    pub(crate) fn iter(&self) -> Iter<'_> {
        Iter { kinds: self.kinds.values(), rows: Merged::empty() }
    }

    pub(crate) fn kinds(&self) -> impl DoubleEndedIterator<Item = &Kind> {
        self.kinds.keys()
    }

    pub(crate) fn range<'map, R: RangeBounds<u32>>(
        &'map self,
        kind: &Kind,
        from: R,
    ) -> impl DoubleEndedIterator<Item = (&'map (Kind, u32), &'map Kept)> + use<'map, R> {
        let merged = match self.kinds.get(kind) {
            Some(rows) => {
                Merged { public: keyed(rows.public(), &from), replay: keyed(rows.replay(), &from) }
            }
            None => Merged::empty(),
        };
        merged.map(Row::pair)
    }

    pub(crate) fn overlapping<'map>(
        &'map self,
        kind: &Kind,
        blocks: &RangeInclusive<u32>,
    ) -> impl DoubleEndedIterator<Item = (&'map (Kind, u32), &'map Kept)> + use<'map> {
        let start = *blocks.start();
        let merged = match self.kinds.get(kind) {
            Some(rows) => Merged {
                public: window(rows.public(), u32::MAX, blocks),
                replay: window(rows.replay(), u32::MAX, blocks),
            },
            None => Merged::empty(),
        };
        merged.filter(move |row| row.blocks.last >= start).map(Row::pair)
    }

    pub(crate) fn sources<'map>(
        &'map self,
        entry: &Entry,
        ranges: RangeInclusive<u32>,
    ) -> impl DoubleEndedIterator<Item = &'map Arc<RangeFile>> + use<'map> {
        let first = ranges.start().saturating_mul(self.per_file);
        let end = ranges.end().saturating_mul(self.per_file).saturating_add(self.per_file - 1);
        let bounds = first..=end;
        let kind = Kind::Storage(Storage::Changes(entry.clone()));
        let merged = match self.kinds.get(&kind) {
            Some(rows) => Merged {
                public: keyed(rows.public(), &bounds),
                replay: keyed(rows.replay(), &bounds),
            },
            None => Merged::empty(),
        };
        merged.map(Row::range_file)
    }

    pub(crate) fn last_block(&self, kind: &Kind, through: u32) -> Option<u32> {
        let rows = self.kinds.get(kind)?;
        let public = keyed(rows.public(), &(..=through)).last().map(|row| row.reach);
        let replay = keyed(rows.replay(), &(..=through)).last().map(|row| row.reach);
        public.max(replay)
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
        let rows = self.kinds.get(kind)?;
        let start = *blocks.start();
        let public = window(rows.public(), *blocks.end(), &blocks)
            .iter()
            .find(|row| row.blocks.last >= start);
        let replay = window(rows.replay(), *blocks.end(), &blocks)
            .iter()
            .find(|row| row.blocks.last >= start);
        match (public, replay) {
            (Some(first_public), Some(first_replay)) => {
                if first_public.key.1 <= first_replay.key.1 {
                    Some(first_public.kept())
                } else {
                    Some(first_replay.kept())
                }
            }
            (Some(row), None) | (None, Some(row)) => Some(row.kept()),
            (None, None) => None,
        }
    }

    /// Selects the public native domains for the storage inputs and Merkle reconstruction.
    pub(crate) fn history(&self, entries: Option<&[Entry]>, blocks: &RangeInclusive<u32>) -> Self {
        let mut selected = BTreeMap::new();
        if let Some(requested) = entries {
            for entry in requested {
                for kind in [
                    Kind::Storage(Storage::Changes(entry.clone())),
                    Kind::Storage(Storage::Snapshot(entry.clone())),
                ] {
                    select_public(&mut selected, &kind, self.kinds.get(&kind), blocks);
                }
            }
            let merkle = Kind::Chain(file::Chain::Merkle);
            select_public(&mut selected, &merkle, self.kinds.get(&merkle), blocks);
        } else {
            for (kind, rows) in self.kinds.as_ref() {
                select_public(&mut selected, kind, Some(rows), blocks);
            }
        }
        Self { kinds: Arc::new(selected), per_file: self.per_file }
    }

    /// Selects the block ranges of the given kinds. Merkle timestamp selection clips on the
    /// catalogue's first block, before the native domain's predecessor.
    pub(crate) fn blocks(&self, kinds: &[Kind], blocks: &RangeInclusive<u32>) -> Self {
        let mut selected = BTreeMap::new();
        let last_key = *blocks.end();
        for kind in kinds {
            let Some(rows) = self.kinds.get(kind) else { continue };
            let public = select(rows.public.as_ref(), last_key, blocks);
            let replay = select(rows.replay.as_ref(), last_key, blocks);
            if public.is_none() && replay.is_none() {
                continue;
            }
            let _ = selected.insert(kind.clone(), Partitions { public, replay });
        }
        Self { kinds: Arc::new(selected), per_file: self.per_file }
    }
}

struct Merged<'map> {
    public: &'map [Row],
    replay: &'map [Row],
}

impl Merged<'_> {
    const fn empty() -> Self {
        Self { public: &[], replay: &[] }
    }
}

impl<'map> Iterator for Merged<'map> {
    type Item = &'map Row;

    fn next(&mut self) -> Option<Self::Item> {
        let take_public = match (self.public.first(), self.replay.first()) {
            (Some(public), Some(replay)) => public.key.1 < replay.key.1,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
        };
        if take_public {
            let (row, rest) = self.public.split_first()?;
            self.public = rest;
            Some(row)
        } else {
            let (row, rest) = self.replay.split_first()?;
            self.replay = rest;
            Some(row)
        }
    }
}

impl DoubleEndedIterator for Merged<'_> {
    fn next_back(&mut self) -> Option<Self::Item> {
        let take_public = match (self.public.last(), self.replay.last()) {
            (Some(public), Some(replay)) => public.key.1 >= replay.key.1,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
        };
        if take_public {
            let (row, rest) = self.public.split_last()?;
            self.public = rest;
            Some(row)
        } else {
            let (row, rest) = self.replay.split_last()?;
            self.replay = rest;
            Some(row)
        }
    }
}

pub(crate) struct Iter<'map> {
    kinds: btree_map::Values<'map, Kind, Partitions>,
    rows: Merged<'map>,
}

impl<'map> Iterator for Iter<'map> {
    type Item = (&'map (Kind, u32), &'map Kept);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(row) = self.rows.next() {
                return Some(row.pair());
            }
            let rows = self.kinds.next()?;
            self.rows = Merged { public: rows.public(), replay: rows.replay() };
        }
    }
}

impl<'map> IntoIterator for &'map Catalogue {
    type Item = (&'map (Kind, u32), &'map Kept);
    type IntoIter = Iter<'map>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

#[cfg(test)]
mod tests {
    use core::ops::RangeInclusive;
    use std::collections::BTreeMap;

    use shukuzo_core::merkle::{Entry, Key};
    use sp_core::H256;

    use super::Catalogue;
    use crate::file::{self, Domain, File, Kind, Range, Record, Storage};
    use crate::import::Direction;
    use crate::pin::Kept;

    impl core::ops::Index<&(Kind, u32)> for Catalogue {
        type Output = Kept;

        fn index(&self, index: &(Kind, u32)) -> &Self::Output {
            self.get(index).expect("the test supplies a present row")
        }
    }

    impl Catalogue {
        pub(crate) fn size(&self) -> usize {
            self.kinds.values().map(|rows| rows.public().len() + rows.replay().len()).sum()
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

    struct Expected {
        key: (Kind, u32),
        blocks: Domain,
        hash: H256,
        public: bool,
    }

    fn kept_row(store: &crate::Store, key: &(Kind, u32), tag: u32, range: Range) -> (Kept, H256) {
        let bytes = ((u64::from(tag) << 32) | u64::from(key.1)).to_le_bytes();
        let file = File::import(&mut bytes.as_slice()).unwrap();
        let hash = file.hash();
        let record = Record { file, range, crc: 0, writes: file::LogicalWrites::default() };
        let kept = Kept::new(&store.core, key, record).unwrap();
        (kept, hash)
    }

    fn ordered_fixture(store: &crate::Store, entry: &Entry) -> (Catalogue, Vec<Expected>) {
        let _files = store.core.files.write();
        let merkle = Kind::Chain(file::Chain::Merkle);
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        let mut catalogue = Catalogue::new_sync();
        let mut rows = Vec::new();
        let mut add = |key: (Kind, u32), tag: u32, range: Range| {
            let blocks = file::domain(&key.0, &range);
            let (kept, hash) = kept_row(store, &key, tag, range);
            catalogue.insert(key.clone(), kept);
            rows.push(Expected { key, blocks, hash, public: true });
        };

        add((merkle.clone(), 0), 1, Range::Snapshot(0));
        let mut block = 1_u32;
        for step in 0_u32..60 {
            let end = block + 2 + (step & 3);
            add((merkle.clone(), block), 100 + step, Range::Changes(block..=end));
            block = end + 1 + u32::from(step.is_multiple_of(5));
        }

        let mut cursor = 0_u32;
        for step in 0_u32..60 {
            let end = (cursor + 3 + (step & 3)).min((cursor / 32) * 32 + 31);
            let range = if step.is_multiple_of(3) {
                Range::Segment(cursor..=end)
            } else {
                Range::Changes(cursor..=end)
            };
            add((changes.clone(), cursor), 200 + step, range);
            cursor = end + 1 + u32::from(step.is_multiple_of(4));
        }

        for (index, row) in rows.iter_mut().enumerate() {
            if index.is_multiple_of(4) {
                catalogue.retire(&row.key, row.hash.as_fixed_bytes());
                row.public = false;
            }
        }
        rows.sort_unstable_by(|left, right| left.key.cmp(&right.key));
        (catalogue, rows)
    }

    fn assert_interleaved<T: PartialEq + core::fmt::Debug, I: DoubleEndedIterator<Item = T>>(
        mut actual: I,
        expected: &[T],
    ) {
        let mut want = expected.iter();
        while let Some(front) = want.next() {
            assert_eq!(actual.next().as_ref(), Some(front));
            assert_eq!(actual.next_back().as_ref(), want.next_back());
        }
        assert_eq!(actual.next(), None);
        assert_eq!(actual.next_back(), None);
    }

    fn row_hash<'row>((row_key, kept): (&'row (Kind, u32), &Kept)) -> (&'row (Kind, u32), H256) {
        (row_key, kept.record().file.hash())
    }

    fn check_window(
        catalogue: &Catalogue,
        rows: &[Expected],
        kind: &Kind,
        window: &RangeInclusive<u32>,
    ) {
        let (low, high) = (*window.start(), *window.end());
        let in_keys: Vec<_> = rows
            .iter()
            .filter(|row| row.key.0 == *kind && window.contains(&row.key.1))
            .map(|row| (&row.key, row.hash))
            .collect();
        assert_interleaved(catalogue.range(kind, low..=high).map(row_hash), &in_keys);
        assert_eq!(
            catalogue.nearest(kind, low..=high, Direction::Forward).map(row_hash),
            in_keys.first().copied(),
        );
        assert_eq!(
            catalogue.nearest(kind, low..=high, Direction::Reverse).map(row_hash),
            in_keys.last().copied(),
        );

        let overlapping: Vec<_> = rows
            .iter()
            .filter(|row| row.key.0 == *kind && row.blocks.first <= high && row.blocks.last >= low)
            .map(|row| (&row.key, row.hash))
            .collect();
        assert_interleaved(catalogue.overlapping(kind, window).map(row_hash), &overlapping);

        let last_block = rows
            .iter()
            .filter(|row| row.key.0 == *kind && row.key.1 <= high)
            .map(|row| row.blocks.last)
            .max();
        assert_eq!(catalogue.last_block(kind, high), last_block);

        let first_overlap = |limit: u32, start: u32| {
            rows.iter()
                .find(|row| {
                    row.key.0 == *kind
                        && row.key.1 <= limit
                        && row.blocks.first <= limit
                        && row.blocks.last >= start
                })
                .map(|row| row.hash)
        };
        assert_eq!(
            catalogue
                .source(kind, window, Direction::Forward)
                .map(|kept| kept.record().file.hash()),
            first_overlap(high, low),
        );
        let reverse = last_block
            .map(|end| end.min(high))
            .filter(|end| *end >= low)
            .and_then(|at| first_overlap(at, at));
        assert_eq!(
            catalogue
                .source(kind, window, Direction::Reverse)
                .map(|kept| kept.record().file.hash()),
            reverse,
        );
    }

    #[test]
    fn windows_match_a_filter_of_ordered_rows() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let entry = Entry::Main(Key::Prefix([7; 32]));
        let merkle = Kind::Chain(file::Chain::Merkle);
        let changes = Kind::Storage(Storage::Changes(entry.clone()));
        let (catalogue, rows) = ordered_fixture(&store, &entry);

        for low in (0_u32..=280).step_by(29) {
            for high in (low..=280).step_by(23) {
                let window = low..=high;
                check_window(&catalogue, &rows, &merkle, &window);
                check_window(&catalogue, &rows, &changes, &window);

                let expected_history: Vec<_> = rows
                    .iter()
                    .filter(|row| row.public && row.blocks.first <= high && row.blocks.last >= low)
                    .map(|row| (&row.key, row.hash))
                    .collect();
                for selected in [
                    catalogue.history(Some(core::slice::from_ref(&entry)), &window),
                    catalogue.history(None, &window),
                ] {
                    let found: Vec<_> = selected
                        .iter()
                        .map(|(key, kept)| (key, kept.record().file.hash()))
                        .collect();
                    assert_eq!(found, expected_history);
                }

                let expected_blocks: Vec<_> = rows
                    .iter()
                    .filter(|row| {
                        row.key.1 <= high && row.blocks.first <= high && row.blocks.last >= low
                    })
                    .map(|row| (&row.key, row.hash))
                    .collect();
                let selected = catalogue.blocks(&[changes.clone(), merkle.clone()], &window);
                let found: Vec<_> =
                    selected.iter().map(|(key, kept)| (key, kept.record().file.hash())).collect();
                assert_eq!(found, expected_blocks);
            }
        }

        for low in 0_u32..=9 {
            for high in low..=9 {
                let (first, end) = (low * 32, high * 32 + 31);
                let expected: Vec<_> = rows
                    .iter()
                    .filter(|row| row.key.0 == changes && row.key.1 >= first && row.key.1 <= end)
                    .map(|row| row.hash)
                    .collect();
                assert_interleaved(
                    catalogue
                        .sources(&entry, low..=high)
                        .map(|file| file.row().1.record().file.hash()),
                    &expected,
                );
            }
        }
    }

    #[test]
    fn nested_rows_match_reach_and_recompute_on_removal() {
        let directory = shukuzo_test_utils::directory::scratch();
        let store = crate::store::tests::open(
            directory.path(),
            &[shukuzo_test_support::spec::small_genesis()],
        );
        let _files = store.core.files.write();
        let kind = Kind::Chain(file::Chain::Block);
        let mut catalogue = Catalogue::new_sync();
        let mut all_rows = Vec::new();
        for (tag, (from, last)) in
            [(1_u32, 31_u32), (10, 15), (20, 25), (40, 50)].into_iter().enumerate()
        {
            let key = (kind.clone(), from);
            let range = Range::Changes(from..=last);
            let (kept, hash) = kept_row(&store, &key, tag as u32 + 1, range);
            catalogue.insert(key.clone(), kept);
            all_rows.push(Expected {
                key,
                blocks: Domain { first: from, last },
                hash,
                public: true,
            });
        }
        for window in [1..=5, 10..=15, 12..=14, 16..=19, 20..=22, 16..=35, 35..=39, 40..=50] {
            check_window(&catalogue, &all_rows, &kind, &window);
        }
        assert_eq!(catalogue.last_block(&kind, 15), Some(31));
        assert_eq!(catalogue.last_block(&kind, 25), Some(31));
        assert_eq!(catalogue.last_block(&kind, 50), Some(50));

        let partial = catalogue.history(None, &(16..=22));
        let partial_keys: Vec<_> = partial.iter().map(|((_, from), _)| *from).collect();
        assert_eq!(partial_keys, [1, 20]);
        assert_eq!(partial.last_block(&kind, 22), Some(31));
        assert_eq!(partial.last_block(&kind, 50), Some(31));
        let tail = catalogue.history(None, &(40..=45));
        assert_eq!(tail.last_block(&kind, 39), None);
        assert_eq!(tail.last_block(&kind, 50), Some(50));

        assert!(catalogue.remove_mut(&(kind.clone(), 1)));
        let remaining = &all_rows[1..];
        for window in [10..=15, 12..=14, 16..=19, 20..=22, 35..=39, 40..=50] {
            check_window(&catalogue, remaining, &kind, &window);
        }
        assert_eq!(catalogue.last_block(&kind, 15), Some(15));
        assert_eq!(catalogue.last_block(&kind, 25), Some(25));
        assert_eq!(catalogue.last_block(&kind, 50), Some(50));

        let (built_outer, _) = kept_row(&store, &(kind.clone(), 1), 11, Range::Changes(1..=31));
        let (built_nested, built_nested_hash) =
            kept_row(&store, &(kind.clone(), 10), 12, Range::Changes(10..=15));
        let replays = BTreeMap::from([((kind.clone(), 10), built_nested_hash.0)]);
        let built = Catalogue::build(
            [((kind.clone(), 10), built_nested), ((kind.clone(), 1), built_outer)],
            &replays,
        );
        assert!(built.replays(&(kind.clone(), 10), built.get(&(kind.clone(), 10)).unwrap()));
        assert_eq!(built.last_block(&kind, 15), Some(31));
        assert_eq!(built.overlapping(&kind, &(16..=20)).count(), 1);
    }
}
