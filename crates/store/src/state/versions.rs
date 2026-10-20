use core::fmt;
use core::ops::{ControlFlow, RangeInclusive};
use std::sync::Arc;

use shukuzo_core::merkle::Entry;

use crate::file::{self, Kind, Storage};
use crate::state::FlatStorage;
use crate::{BlockTrie, StoreError};

/// The key's value at one block from the first source that answered, `Some(None)` where that
/// block deleted it.
type Answer = Option<Option<Vec<u8>>>;

/// The blocks of each kept segment interval: its Merkle segment lists every entry the interval
/// writes, and each written entry has a Changes segment of the same blocks, so every other entry
/// is unchanged there.
fn drained(published: &crate::store::Published) -> impl Iterator<Item = RangeInclusive<u32>> {
    let merkle = Kind::Chain(file::Chain::Merkle);
    published
        .catalogue
        .range((merkle.clone(), 0)..=(merkle, u32::MAX))
        .filter_map(|(_, record)| segment_blocks(&record.record().range))
}

/// The blocks of a segment record, and nothing for any other record.
fn segment_blocks(range: &file::Range) -> Option<RangeInclusive<u32>> {
    match range {
        file::Range::Segment(blocks) => Some(blocks.clone()),
        file::Range::Snapshot(_) | file::Range::Changes(_) => None,
    }
}

/// The first block of `persisted` that the recorded ranges and the generations do not cover, or
/// past its end when they cover it all; `Break` when the read was cancelled.
fn covered(
    published: &crate::store::Published,
    entry: &Entry,
    persisted: &RangeInclusive<u32>,
    stop: &dyn Fn() -> bool,
) -> ControlFlow<(), u64> {
    let persisted_end = *persisted.end();
    let kind = Kind::Storage(Storage::Changes(entry.clone()));
    let mut changed = published
        .catalogue
        .range((kind.clone(), 0)..=(kind, u32::MAX))
        .map(|(_, record)| record.record().range.blocks())
        .peekable();
    let mut intervals = drained(published).peekable();
    let mut generations = published
        .generations
        .iter()
        .map(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
            range.clone()
        })
        .peekable();
    let mut next = u64::from((*persisted.start()).max(1));
    while next <= u64::from(persisted_end) {
        if stop() {
            return ControlFlow::Break(());
        }
        let source = [changed.peek(), intervals.peek(), generations.peek()]
            .into_iter()
            .enumerate()
            .filter_map(|(index, range)| range.map(|range| (index, *range.start())))
            .min_by_key(|(_, start)| *start)
            .map(|(index, _)| index);
        let range = match source {
            Some(0) => changed.next(),
            Some(1) => intervals.next(),
            Some(_) => generations.next(),
            None => None,
        };
        let Some(range) = range else { break };
        if u64::from(*range.start()) > next {
            break;
        }
        next = next.max(u64::from(*range.end()) + 1);
    }
    ControlFlow::Continue(next)
}

/// The first block of `persisted` at which the entry may have changed without a recorded range
/// covering it: `Break(Some(block))`, or `Break(None)` when the read was cancelled.
fn gap(
    published: &crate::store::Published,
    entry: &Entry,
    persisted: RangeInclusive<u32>,
    chain: &sp_core::H256,
    stop: &dyn Fn() -> bool,
) -> Result<ControlFlow<Option<u32>>, StoreError> {
    let persisted_end = *persisted.end();
    if persisted.is_empty() {
        return Ok(ControlFlow::Continue(()));
    }
    let ControlFlow::Continue(reached) = covered(published, entry, &persisted, stop) else {
        return Ok(ControlFlow::Break(None));
    };
    if reached > u64::from(persisted_end) {
        return Ok(ControlFlow::Continue(()));
    }
    let mut constants =
        crate::inventory::entry_constant(chain, published, entry, persisted_end, stop);
    let mut closed = match next_constant(&mut constants)? {
        ControlFlow::Continue(range) => range,
        ControlFlow::Break(()) => return Ok(ControlFlow::Break(None)),
    };
    let kind = Kind::Storage(Storage::Changes(entry.clone()));
    let mut changed = published
        .catalogue
        .range((kind.clone(), 0)..=(kind, u32::MAX))
        .map(|(_, record)| record.record().range.blocks())
        .peekable();
    let mut intervals = drained(published).peekable();
    let mut generations = published
        .generations
        .iter()
        .map(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
            range.clone()
        })
        .peekable();
    let mut next = u64::from((*persisted.start()).max(1));
    while next <= u64::from(persisted_end) {
        if stop() {
            return Ok(ControlFlow::Break(None));
        }
        let selected = [closed.as_ref(), changed.peek(), intervals.peek(), generations.peek()]
            .into_iter()
            .enumerate()
            .filter_map(|(index, range)| range.map(|range| (index, *range.start())))
            .min_by_key(|(_, start)| *start)
            .map(|(index, _)| index);
        let range = match selected {
            Some(0) => {
                let taken = closed.take();
                closed = match next_constant(&mut constants)? {
                    ControlFlow::Continue(following) => following,
                    ControlFlow::Break(()) => return Ok(ControlFlow::Break(None)),
                };
                taken
            }
            Some(1) => changed.next(),
            Some(2) => intervals.next(),
            Some(_) => generations.next(),
            None => None,
        };
        let uncovered = u32::try_from(next).expect("a block below the persisted end is a number");
        let Some(range) = range else { return Ok(ControlFlow::Break(Some(uncovered))) };
        if u64::from(*range.start()) > next {
            return Ok(ControlFlow::Break(Some(uncovered)));
        }
        next = next.max(u64::from(*range.end()) + 1);
    }
    Ok(ControlFlow::Continue(()))
}

/// The next constant interval of the entry, or `Continue(None)` when there is none.
fn next_constant<E>(
    constants: &mut impl Iterator<Item = Result<ControlFlow<(), RangeInclusive<u32>>, E>>,
) -> Result<ControlFlow<(), Option<RangeInclusive<u32>>>, StoreError>
where
    StoreError: From<E>,
{
    match constants.next().transpose()? {
        Some(ControlFlow::Continue(range)) => Ok(ControlFlow::Continue(Some(range))),
        Some(ControlFlow::Break(())) => Ok(ControlFlow::Break(())),
        None => Ok(ControlFlow::Continue(None)),
    }
}

pub(crate) fn read<'read, F: FnMut() -> bool>(
    state: &'read BlockTrie<FlatStorage>,
    child: Option<&'read [u8]>,
    key: &'read [u8],
    blocks: RangeInclusive<u32>,
    cancelled: F,
) -> Result<ControlFlow<u32, Option<Versions<'read, F>>>, StoreError> {
    #[expect(
        clippy::disallowed_types,
        reason = "the gap scan and the stop test of its constant intervals share one cancellation callback"
    )]
    let cancelled = core::cell::RefCell::new(cancelled);
    let flat = state.flat();
    crate::availability::requested(&blocks, flat.position()?.number)?;
    if (cancelled.borrow_mut())() {
        return Ok(ControlFlow::Continue(None));
    }
    let entry = match child {
        Some(child) => Entry::Child(Box::from(child)),
        None => Entry::Main(Entry::of(key).into_owned()),
    };
    let (Some(base), payloads) = flat.resolved() else {
        return Err(StoreError::MissingHistory { block: *blocks.start() });
    };
    let persisted_end = base.min(*blocks.end());
    let hold = flat.publication.hold(*blocks.start()).captured();
    if (cancelled.borrow_mut())() {
        return Ok(ControlFlow::Continue(None));
    }
    let published = flat.publication.committed();
    hold.check(&published.published, *blocks.start())?;
    let persisted = *blocks.start()..=persisted_end;
    let genesis = flat.chain.genesis_hash();
    let outcome =
        gap(&published.published, &entry, persisted, &genesis, &|| (cancelled.borrow_mut())())?;
    match outcome {
        ControlFlow::Continue(()) => {}
        ControlFlow::Break(Some(uncovered)) => return Ok(ControlFlow::Break(uncovered)),
        ControlFlow::Break(None) => return Ok(ControlFlow::Continue(None)),
    }
    let iterator = Versions {
        state,
        child,
        key,
        entry,
        blocks: blocks.clone(),
        base,
        after: None,
        cursor: None,
        payloads,
        _hold: hold,
        cancelled: cancelled.into_inner(),
        done: false,
    };
    Ok(ControlFlow::Continue(Some(iterator)))
}

/// Iterator over the versions of one key across a block range.
pub struct Versions<'read, F> {
    state: &'read BlockTrie<FlatStorage>,
    child: Option<&'read [u8]>,
    key: &'read [u8],
    entry: Entry,
    blocks: RangeInclusive<u32>,
    base: u32,
    after: Option<u32>,
    cursor: Option<VersionCursor>,
    payloads: Vec<Arc<crate::changes::Changes>>,
    /// Bounded work retains its lease. A client owns the State's captured sources.
    _hold: crate::store::Hold,
    cancelled: F,
    done: bool,
}

impl<F> fmt::Debug for Versions<'_, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("Versions");
        let _ =
            shown.field("key", &self.key).field("blocks", &self.blocks).field("base", &self.base);
        shown.field("after", &self.after).field("done", &self.done).finish_non_exhaustive()
    }
}

impl<F: FnMut() -> bool> Versions<'_, F> {
    /// Uses the captured key index to find the next write in a committed lineage.
    fn generation_first(
        &mut self,
        published: &crate::store::Committed,
        floor: u32,
        persisted_end: u32,
    ) -> ControlFlow<(), Option<(Arc<crate::changes::Changes>, u32)>> {
        if floor > persisted_end {
            return ControlFlow::Continue(None);
        }
        for (_, range, lineage) in &published.sources {
            if (self.cancelled)() {
                return ControlFlow::Break(());
            }
            if *range.end() < floor || *range.start() > persisted_end {
                continue;
            }
            if let Some(row) = crate::state::held_version_from(
                lineage.overlays(),
                self.child,
                self.key,
                floor..=persisted_end,
            ) {
                return ControlFlow::Continue(Some(row));
            }
        }
        ControlFlow::Continue(None)
    }

    /// The first write in the State's unfinalized branch.
    fn branch_first(
        &mut self,
        floor: u32,
    ) -> ControlFlow<(), Option<(Arc<crate::changes::Changes>, u32)>> {
        for changes in &self.payloads {
            if (self.cancelled)() {
                return ControlFlow::Break(());
            }
            if changes.number() < floor || changes.number() <= self.base {
                continue;
            }
            if changes.number() > *self.blocks.end() {
                break;
            }
            if let Some(index) = crate::generation::written(changes, self.child, self.key) {
                return ControlFlow::Continue(Some((Arc::clone(changes), index)));
            }
        }
        ControlFlow::Continue(None)
    }

    fn step(&mut self) -> Result<Option<StorageVersion>, StoreError> {
        let flat = self.state.flat();
        let first = match self.after {
            Some(number) => number.checked_add(1),
            None => Some(*self.blocks.start()),
        };
        let Some(floor) = first.filter(|floor| floor <= self.blocks.end()) else { return Ok(None) };
        if (self.cancelled)() {
            return Ok(None);
        }

        let published = flat.publication.committed();
        let persisted_end = self.base.min(*self.blocks.end());
        if self.cursor.is_none() && floor <= persisted_end {
            self.cursor = Some(VersionCursor::new(
                published,
                &flat.chain.genesis_hash(),
                flat.chain.blocks_per_file(),
                &self.entry,
                self.key,
                floor..=persisted_end,
            )?);
        }
        let file_number = match &mut self.cursor {
            Some(cursor) => match cursor.next(&mut self.cancelled)? {
                ControlFlow::Continue(number) => number,
                ControlFlow::Break(()) => return Ok(None),
            },
            None => None,
        };
        let ControlFlow::Continue(mut overlay) =
            self.generation_first(published, floor, persisted_end)
        else {
            return Ok(None);
        };
        if file_number.is_none() && overlay.is_none() {
            let ControlFlow::Continue(branch) = self.branch_first(floor) else { return Ok(None) };
            overlay = branch;
        }
        let overlay_number = overlay.as_ref().map(|(changes, _)| changes.number());
        let Some(number) = [file_number, overlay_number].into_iter().flatten().min() else {
            return Ok(None);
        };
        let mut value = None;
        if overlay_number == Some(number)
            && let Some((changes, index)) = overlay
        {
            answer(
                &mut value,
                crate::generation::value(&changes, index).map(|stored| stored.bytes),
            );
        }
        self.finish(number, file_number, value)
    }

    /// Reads the file sources of the version at `number` into `value` and returns the version.
    fn finish(
        &mut self,
        number: u32,
        file_number: Option<u32>,
        mut value: Answer,
    ) -> Result<Option<StorageVersion>, StoreError> {
        if file_number == Some(number) {
            // reason: a file number comes from the cursor retained above.
            let cursor = self.cursor.as_mut().expect("a selected file has a cursor");
            if cursor.read(number, &mut value, &mut self.cancelled)? == ControlFlow::Break(()) {
                return Ok(None);
            }
        }
        if (self.cancelled)() {
            return Ok(None);
        }
        let Some(value) = value else { return Err(StoreError::MissingVersion { block: number }) };
        self.after = Some(number);
        Ok(Some(StorageVersion { number, value }))
    }
}

impl<F: FnMut() -> bool> Iterator for Versions<'_, F> {
    type Item = Result<(u32, Option<Vec<u8>>), StoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        match self.step() {
            Ok(Some(version)) => Some(Ok((version.number, version.value))),
            Ok(None) => {
                self.done = true;
                None
            }
            Err(error) => {
                self.done = true;
                Some(Err(error))
            }
        }
    }
}

struct VersionCursor {
    catalogue: crate::store::Catalogue,
    ranges: crate::store::Ranges,
    indexes: crate::state::index::Indexes,
    flat: Option<crate::import::history::point::FlatRow>,
    entry: Entry,
    key: Vec<u8>,
    chain: sp_core::H256,
    blocks_per_file: u32,
    blocks: RangeInclusive<u32>,
    interval: u64,
    rows: Vec<file::raw::paged::rows::KeyRows<'static>>,
    pending: std::collections::VecDeque<Pending>,
}

/// A file of the interval that holds the key, with the first block it can serve.
struct Pending {
    first: u32,
    held: crate::pin::Pin<'static>,
}

/// The value of a key at the block that wrote it; `None` where that block deleted the key.
struct StorageVersion {
    number: u32,
    value: Option<Vec<u8>>,
}

impl VersionCursor {
    fn new(
        published: &crate::store::Committed,
        chain: &sp_core::H256,
        blocks_per_file: u32,
        entry: &Entry,
        key: &[u8],
        blocks: RangeInclusive<u32>,
    ) -> Result<Self, StoreError> {
        let first = *blocks.start() / blocks_per_file;
        let point = crate::import::history::point::EntryKey { entry, key };
        let flat = crate::import::history::point::flat(
            published,
            &point,
            &mut shukuzo_core::memory::Charge::default(),
        )?;
        Ok(Self {
            catalogue: published.published.catalogue.clone(),
            ranges: published.published.ranges.clone(),
            indexes: published.published.indexes.clone(),
            flat,
            entry: entry.clone(),
            key: Vec::from(key),
            chain: *chain,
            blocks_per_file,
            blocks,
            interval: u64::from(first),
            rows: Vec::new(),
            pending: std::collections::VecDeque::new(),
        })
    }

    fn interval(&self) -> Option<u32> {
        let last = *self.blocks.end() / self.blocks_per_file;
        if self.interval > u64::from(last) {
            return None;
        }
        let first = u32::try_from(self.interval)
            .expect("an interval at or below the last interval is a block number");
        let mut flat = self
            .flat
            .as_ref()
            .and_then(|row| row.value().next(first))
            .filter(|range| *range <= last);
        while let Some(range) = flat {
            let Some(row) = self.flat.as_ref() else { break };
            if !self.indexes.contains_key(&(range * self.blocks_per_file)) {
                break;
            }
            flat = range
                .checked_add(1)
                .and_then(|next| row.value().next(next))
                .filter(|range| *range <= last);
        }
        let indexed = self
            .indexes
            .range(first * self.blocks_per_file..=*self.blocks.end())
            .find_map(|(first, index)| {
                index
                    .keys(&self.entry)
                    .and_then(|keys| keys.get(self.key.as_slice()))
                    .map(|_| first / self.blocks_per_file)
            });
        [flat, indexed].into_iter().flatten().min()
    }

    /// The files of the interval's key index that hold the key within the blocks.
    fn indexed_files(
        &self,
        index: &crate::state::index::Index,
        cancelled: &mut impl FnMut() -> bool,
    ) -> Result<ControlFlow<(), Vec<Pending>>, StoreError> {
        let mut files = Vec::new();
        let Some(places) = index.keys(&self.entry).and_then(|keys| keys.get(self.key.as_slice()))
        else {
            return Ok(ControlFlow::Continue(files));
        };
        let kind = Kind::Storage(Storage::Changes(self.entry.clone()));
        for place in places
            .iter()
            .filter(|place| place.first <= *self.blocks.end() && place.last >= *self.blocks.start())
        {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            let Some(kept) = self.catalogue.get(&(kind.clone(), place.segment)) else {
                return Err(StoreError::MissingSegment { block: place.segment });
            };
            files.push(Pending {
                first: place.first.max(*self.blocks.start()),
                held: kept.held(&self.chain, &kind).owned(),
            });
        }
        Ok(ControlFlow::Continue(files))
    }

    /// The files of an interval without a key index that hold the entry within the blocks.
    fn listed_files(
        &self,
        interval: u32,
        cancelled: &mut impl FnMut() -> bool,
    ) -> ControlFlow<(), Vec<Pending>> {
        let mut files = Vec::new();
        for file in crate::import::history::point::sources(&self.ranges, &self.entry, interval) {
            if cancelled() {
                return ControlFlow::Break(());
            }
            let ((kind, _), kept) = file.row();
            let blocks = kept.record().range.blocks();
            if blocks.start() <= self.blocks.end() && blocks.end() >= self.blocks.start() {
                files.push(Pending {
                    first: (*blocks.start()).max(*self.blocks.start()),
                    held: kept.held(&self.chain, kind).owned(),
                });
            }
        }
        ControlFlow::Continue(files)
    }

    fn select(
        &mut self,
        interval: u32,
        cancelled: &mut impl FnMut() -> bool,
    ) -> Result<ControlFlow<()>, StoreError> {
        let first = interval * self.blocks_per_file;
        let found = match self.indexes.get(&first) {
            Some(index) => self.indexed_files(index, cancelled)?,
            None => self.listed_files(interval, cancelled),
        };
        let ControlFlow::Continue(mut files) = found else { return Ok(ControlFlow::Break(())) };
        files.sort_unstable_by_key(|file| file.first);
        self.pending = std::collections::VecDeque::from(files);
        Ok(ControlFlow::Continue(()))
    }

    fn next(
        &mut self,
        cancelled: &mut impl FnMut() -> bool,
    ) -> Result<ControlFlow<(), Option<u32>>, StoreError> {
        loop {
            let mut next = None;
            let mut index = 0;
            while let Some(row) = self.rows.get_mut(index) {
                if cancelled() {
                    return Ok(ControlFlow::Break(()));
                }
                match row.version()? {
                    Some(number) => {
                        next = Some(match next {
                            Some(prior) => number.min(prior),
                            None => number,
                        });
                        index += 1;
                    }
                    None => {
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "the loop condition just found a row at index"
                        )]
                        let _ = self.rows.swap_remove(index);
                    }
                }
            }
            while self
                .pending
                .front()
                .is_some_and(|file| next.is_none_or(|number| file.first <= number))
            {
                if cancelled() {
                    return Ok(ControlFlow::Break(()));
                }
                // reason: the pending front was just selected by its first possible block.
                let Pending { held, first: _ } =
                    self.pending.pop_front().expect("a selected segment is still pending");
                let Ok(()) = self.rows.try_reserve(1) else { return Err(StoreError::OutOfMemory) };
                let pin = held;
                let workspace = pin.read_bytes()?;
                let mut rows = file::raw::paged::rows::KeyRows::new(
                    pin.into_raw(workspace)?,
                    self.blocks.clone(),
                    None,
                );
                rows.seek_versions(self.key.clone());
                if let Some(number) = rows.version()? {
                    next = Some(match next {
                        Some(prior) => number.min(prior),
                        None => number,
                    });
                    self.rows.push(rows);
                }
            }
            if next.is_some() {
                return Ok(ControlFlow::Continue(next));
            }
            let Some(interval) = self.interval() else { return Ok(ControlFlow::Continue(None)) };
            self.interval = u64::from(interval) + 1;
            if self.select(interval, cancelled)? == ControlFlow::Break(()) {
                return Ok(ControlFlow::Break(()));
            }
        }
    }

    fn read(
        &mut self,
        number: u32,
        value: &mut Answer,
        cancelled: &mut impl FnMut() -> bool,
    ) -> Result<ControlFlow<()>, StoreError> {
        for rows in &mut self.rows {
            if cancelled() {
                return Ok(ControlFlow::Break(()));
            }
            if rows.version()? != Some(number) {
                continue;
            }
            // reason: version selected the cursor's next row, and required sizes that same row.
            let required = rows.required()?.expect("a selected version has a row size");
            // reason: no cursor advance intervenes between required and this read.
            let page = rows.read(required)?.expect("a selected version has a row");
            for row in page {
                if value.is_none() {
                    *value = Some(file::storage(row.payload())?.map(
                        |shukuzo_core::merkle::StorageBytes { hashed: _, bytes }| Vec::from(bytes),
                    ));
                }
            }
        }
        Ok(ControlFlow::Continue(()))
    }
}

/// Keeps `bytes` as the answer where no earlier source answered: the held lineage and the
/// generations are read before the files, which hold the same versions.
fn answer(current: &mut Answer, bytes: Option<&[u8]>) {
    if current.is_none() {
        *current = Some(bytes.map(Vec::from));
    }
}

#[cfg(test)]
pub(crate) mod tests;
