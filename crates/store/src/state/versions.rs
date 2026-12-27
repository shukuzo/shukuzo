use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use shukuzo_kernel::blocks;

use crate::file::{self, Kind, Storage};
use crate::state::held::{Place, Trie};
use crate::{BlockTrie, StoreError};

/// The key's value at one block from the first source that answered, `Some(None)` where that
/// block deleted it.
type Answer = Option<Option<Vec<u8>>>;

fn segment_blocks(range: &file::Range) -> Option<RangeInclusive<u32>> {
    match range {
        file::Range::Segment(blocks) => Some(blocks.clone()),
        file::Range::Snapshot(_) | file::Range::Changes(_) => None,
    }
}

/// The blocks of each kept segment interval overlapping `blocks`: its Merkle segment lists every entry the interval
/// writes, and each written entry has a Changes segment of the same blocks, so every other entry
/// is unchanged there.
fn drained<'map>(
    published: &'map crate::store::Published,
    blocks: &RangeInclusive<u32>,
) -> impl Iterator<Item = RangeInclusive<u32>> + use<'map> {
    let merkle = Kind::Chain(file::Chain::Merkle);
    published
        .catalogue
        .overlapping(&merkle, blocks)
        .filter_map(|(_, record)| segment_blocks(&record.record().range))
}

/// Whether every block in `persisted` has a recorded range covering `entry`.
fn covered(
    published: &crate::store::Published,
    entry: &Entry,
    persisted: RangeInclusive<u32>,
    chain: &sp_core::H256,
    budget: Option<&Arc<Budget>>,
) -> Result<bool, StoreError> {
    let persisted_end = *persisted.end();
    if persisted.is_empty() {
        return Ok(true);
    }
    let mut constants = None;
    let kind = Kind::Storage(Storage::Changes(entry.clone()));
    let mut changed = published
        .catalogue
        .overlapping(&kind, &persisted)
        .map(|(_, record)| record.record().range.blocks())
        .peekable();
    let mut intervals = drained(published, &persisted).peekable();
    let mut generations = published
        .generations
        .iter()
        .map(|crate::store::LiveGeneration { ordinal: _, blocks: range, generation: _ }| {
            range.clone()
        })
        .peekable();
    let mut next = u64::from((*persisted.start()).max(1));
    // Bound: consume one interval reaching or preceding next, or report the gap.
    while next <= u64::from(persisted_end) {
        let block = u32::try_from(next).expect("a block below the persisted end is a number");
        let range = if let Some(range) = changed.next_if(|range| *range.start() <= block) {
            range
        } else if let Some(range) = intervals.next_if(|range| *range.start() <= block) {
            range
        } else if let Some(range) = generations.next_if(|range| *range.start() <= block) {
            range
        } else {
            let remaining = constants.get_or_insert_with(|| {
                crate::inventory::entry_constant(
                    chain,
                    published,
                    entry,
                    block..=persisted_end,
                    budget,
                )
            });
            let Some(range) = remaining.next().transpose()? else { return Ok(false) };
            range
        };
        let Some(end) = blocks::advance(next, *range.start(), *range.end()) else {
            return Ok(false);
        };
        next = end;
    }
    Ok(true)
}

pub(crate) fn read<'read>(
    state: &'read BlockTrie,
    child: Option<&'read [u8]>,
    key: &'read [u8],
    blocks: RangeInclusive<u32>,
) -> Result<Option<Versions<'read>>, StoreError> {
    let flat = state.flat();
    crate::availability::through(&blocks, flat.position()?.number)?;
    let entry = match child {
        Some(child) => Entry::Child(Box::from(child)),
        None => Entry::Main(Entry::of(key).into_owned()),
    };
    let Some(crate::block::Key { number: base, hash: _ }) = flat.at else {
        return Err(StoreError::MissingHistory { block: *blocks.start() });
    };
    let persisted_end = base.min(*blocks.end());
    let hold = flat.publication.hold(*blocks.start()).captured();
    let published = flat.publication.committed();
    hold.check(&published.published, *blocks.start())?;
    let persisted = *blocks.start()..=persisted_end;
    let genesis = flat.chain.genesis_hash();
    if !covered(&published.published, &entry, persisted, &genesis, flat.publication.budget())? {
        return Ok(None);
    }
    let branch = flat.branch();
    let newest = branch.get(Trie::of(child), key);
    let held = newest
        .into_iter()
        .flat_map(|newest| branch.history(newest, *blocks.start()))
        .filter(|place| place.number() <= *blocks.end())
        .collect();
    Ok(Some(Versions {
        state,
        key,
        entry,
        floor: Some(*blocks.start()),
        blocks,
        base,
        cursor: None,
        held,
        hold,
    }))
}

/// Iterator over the versions of one key across a block range.
pub struct Versions<'read> {
    state: &'read BlockTrie,
    key: &'read [u8],
    entry: Entry,
    floor: Option<u32>,
    blocks: RangeInclusive<u32>,
    base: u32,
    cursor: Option<VersionCursor>,
    /// The held writes of the range still to hand out, newest first.
    held: Vec<Place>,
    /// Bounded work retains its lease. A client owns the State's captured sources.
    #[expect(
        dead_code,
        reason = "keeps the bounded version read's publication lease held until drop"
    )]
    hold: crate::store::Hold,
}

impl fmt::Debug for Versions<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut shown = f.debug_struct("Versions");
        let _ =
            shown.field("key", &self.key).field("blocks", &self.blocks).field("base", &self.base);
        shown.field("floor", &self.floor).finish_non_exhaustive()
    }
}

impl Versions<'_> {
    fn step(&mut self, floor: u32) -> Result<Option<StorageVersion>, StoreError> {
        let flat = self.state.flat();
        let persisted_end = self.base.min(*self.blocks.end());
        if self.cursor.is_none() && floor <= persisted_end {
            self.cursor = Some(VersionCursor::try_new(
                &flat.publication,
                &flat.chain.genesis_hash(),
                flat.chain.blocks_per_file(),
                &self.entry,
                self.key,
                floor..=persisted_end,
            )?);
        }
        let file_number = match &mut self.cursor {
            Some(cursor) => cursor.next()?,
            None => None,
        };
        let held = self.held.last().copied();
        let Some(number) = [file_number, held.map(Place::number)].into_iter().flatten().min()
        else {
            return Ok(None);
        };
        let mut value = None;
        if let Some(place) = held
            && place.number() == number
        {
            let _ = self.held.pop();
            let changes = flat.branch().changes(place);
            answer(
                &mut value,
                crate::generation::value(changes, place.item()).map(|stored| stored.bytes),
            );
        }
        if file_number == Some(number) {
            // reason: a file number comes from the cursor retained above.
            let cursor = self.cursor.as_mut().expect("a selected file has a cursor");
            cursor.read(number, &mut value)?;
        }
        let Some(value) = value else { return Err(StoreError::MissingVersion { block: number }) };
        Ok(Some(StorageVersion { number, value }))
    }
}

impl Iterator for Versions<'_> {
    type Item = Result<(u32, Option<Vec<u8>>), StoreError>;
    fn next(&mut self) -> Option<Self::Item> {
        let floor = self.floor.take()?;
        let version = match self.step(floor) {
            Ok(version) => version?,
            Err(error) => return Some(Err(error)),
        };
        self.floor = version.number.checked_add(1).filter(|next| next <= self.blocks.end());
        Some(Ok((version.number, version.value)))
    }
}

struct VersionCursor {
    catalogue: crate::store::Catalogue,
    indexes: crate::state::index::Indexes,
    flat: Option<crate::state::flat::Kept>,
    entry: Entry,
    key: Vec<u8>,
    chain: sp_core::H256,
    blocks_per_file: u32,
    blocks: RangeInclusive<u32>,
    interval: u64,
    /// The open files, each with the charge its reader holds.
    rows: Vec<(file::raw::paged::rows::KeyRows<'static>, Charge)>,
    pending: std::collections::VecDeque<Pending>,
    budget: Option<Arc<Budget>>,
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
    fn try_new(
        publication: &crate::state::kept::Publication,
        chain: &sp_core::H256,
        blocks_per_file: u32,
        entry: &Entry,
        key: &[u8],
        blocks: RangeInclusive<u32>,
    ) -> Result<Self, StoreError> {
        let first = *blocks.start() / blocks_per_file;
        let point = crate::import::history::point::EntryKey { entry, key };
        let published = publication.committed();
        let mut admit = crate::import::charge(publication.budget(), 0)?;
        let flat = crate::import::history::point::flat(published, &point, &mut admit)?;
        Ok(Self {
            catalogue: published.published.catalogue.clone(),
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
            budget: publication.budget().cloned(),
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
            .and_then(|row| row.history().next(first))
            .filter(|range| *range <= last);
        // Bound: takes the next later history range until unindexed, overflow or past last.
        while let Some(range) = flat {
            let Some(row) = self.flat.as_ref() else { break };
            if !self.indexes.contains_key(&(range * self.blocks_per_file)) {
                break;
            }
            flat = range
                .checked_add(1)
                .and_then(|next| row.history().next(next))
                .filter(|range| *range <= last);
        }
        let range = first * self.blocks_per_file..=*self.blocks.end();
        let mut indexed = None;
        for (key, index) in &self.indexes {
            if range.contains(key)
                && index.keys(&self.entry).and_then(|keys| keys.get(self.key.as_slice())).is_some()
            {
                indexed = Some(key / self.blocks_per_file);
                break;
            }
        }
        [flat, indexed].into_iter().flatten().min()
    }

    /// The files of the interval's key index that hold the key within the blocks.
    fn indexed_files(
        &self,
        index: &crate::state::index::Index,
    ) -> Result<Vec<Pending>, StoreError> {
        let mut files = Vec::new();
        let Some(places) = index.keys(&self.entry).and_then(|keys| keys.get(self.key.as_slice()))
        else {
            return Ok(files);
        };
        let kind = Kind::Storage(Storage::Changes(self.entry.clone()));
        for place in places
            .iter()
            .filter(|place| place.first <= *self.blocks.end() && place.last >= *self.blocks.start())
        {
            let Some(kept) = self.catalogue.get(&(kind.clone(), place.segment)) else {
                return Err(StoreError::MissingSegment { block: place.segment });
            };
            files.push(Pending {
                first: place.first.max(*self.blocks.start()),
                held: kept.held(&self.chain, &kind).owned(),
            });
        }
        Ok(files)
    }

    /// The files of an interval without a key index that hold the entry within the blocks.
    fn listed_files(&self, interval: u32) -> Vec<Pending> {
        let mut files = Vec::new();
        for file in crate::import::history::point::sources(&self.catalogue, &self.entry, interval) {
            let ((kind, _), kept) = file.row();
            let blocks = kept.record().range.blocks();
            if blocks.start() <= self.blocks.end() && blocks.end() >= self.blocks.start() {
                files.push(Pending {
                    first: (*blocks.start()).max(*self.blocks.start()),
                    held: kept.held(&self.chain, kind).owned(),
                });
            }
        }
        files
    }

    fn select(&mut self, interval: u32) -> Result<(), StoreError> {
        let first = interval * self.blocks_per_file;
        let mut files = match self.indexes.get(&first) {
            Some(index) => self.indexed_files(index)?,
            None => self.listed_files(interval),
        };
        files.sort_unstable_by_key(|file| file.first);
        self.pending = std::collections::VecDeque::from(files);
        Ok(())
    }

    fn next(&mut self) -> Result<Option<u32>, StoreError> {
        // Bound: returns a block or selects a strictly later interval until exhausted.
        loop {
            let mut next = None;
            let mut index = 0;
            // Bound: advances past a live row or swap-removes a spent row until none remain.
            while let Some((row, _)) = self.rows.get_mut(index) {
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
            // Bound: pops one eligible pending file until the front starts later or empty.
            while self
                .pending
                .front()
                .is_some_and(|file| next.is_none_or(|number| file.first <= number))
            {
                // reason: the pending front was just selected by its first possible block.
                let Pending { held, first: _ } =
                    self.pending.pop_front().expect("a selected segment is still pending");
                let Ok(()) = self.rows.try_reserve(1) else { return Err(StoreError::OutOfMemory) };
                let (pages, charge) = held.charged(self.budget.as_ref())?;
                let mut rows =
                    file::raw::paged::rows::KeyRows::new(pages, self.blocks.clone(), None);
                rows.seek_versions(self.key.clone(), crate::generation::Direction::Forward);
                if let Some(number) = rows.version()? {
                    next = Some(match next {
                        Some(prior) => number.min(prior),
                        None => number,
                    });
                    self.rows.push((rows, charge));
                }
            }
            if next.is_some() {
                return Ok(next);
            }
            let Some(interval) = self.interval() else { return Ok(None) };
            self.interval = u64::from(interval) + 1;
            self.select(interval)?;
        }
    }

    fn read(&mut self, number: u32, value: &mut Answer) -> Result<(), StoreError> {
        for (rows, _) in &mut self.rows {
            if rows.version()? != Some(number) {
                continue;
            }
            // reason: version selected the cursor's next row, and required sizes that same row.
            let required = rows.required()?.expect("a selected version has a row size");
            let _row_guard = crate::import::charge(
                self.budget.as_ref(),
                required.saturating_sub(rows.key_scan_bytes()?),
            )?;
            // reason: no cursor advance intervenes between required and this read.
            let page = rows.read(required)?.expect("a selected version has a row");
            for row in page {
                if value.is_none() {
                    *value = Some(row.into_stored()?.map(|stored| stored.bytes));
                }
            }
        }
        Ok(())
    }
}

/// Keeps `bytes` as the answer where no earlier source answered: the held writes are read before
/// the files, which hold the same versions.
fn answer(current: &mut Answer, bytes: Option<&[u8]>) {
    if current.is_none() {
        *current = Some(bytes.map(Vec::from));
    }
}

#[cfg(test)]
pub(crate) mod tests;
