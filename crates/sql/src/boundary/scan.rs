//! Batch deliveries from stateless node-side cursor positions.

use core::num::{NonZeroU32, NonZeroUsize};
use std::collections::BTreeSet;
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested, Strings};
use shukuzo_store::{ReadView, StoreError, file};

use crate::block::set::BlockSet;
use crate::boundary::{
    Answer, BlockHeaders, Blocks, Count, Failure, Groups, Handle, NextOrdinals, NextPostings,
    Reads, Wanted,
};

pub(crate) fn size(rows: NonZeroU32) -> NonZeroUsize {
    NonZeroUsize::try_from(rows).expect("all block counts fit usize")
}

/// The writes of one delivery, in columns.
#[derive(Debug, Default, Decode, Encode)]
pub struct Versions {
    keys: Strings,
    blocks: Vec<u32>,
    /// Whether each write's value is hashed; none for a deletion.
    hashed: Vec<Option<bool>>,
    /// The written values, empty for a deletion.
    values: Strings,
}

impl Versions {
    /// The writes in the order they were read.
    pub(crate) fn iter(&self) -> impl Iterator<Item = file::Version<'_>> {
        (0..self.len()).map(|index| self.get(index).expect("each column has every write"))
    }

    /// Adds `row`; `charge` holds what the columns reserve.
    fn push(&mut self, row: &file::Version<'_>, charge: &mut Charge) -> Result<(), StoreError> {
        let file::Version { key, block, value } = row;
        let hashed = value.as_ref().map(|value| value.hashed);
        let value = value.as_ref().map(|value| value.bytes).unwrap_or(&[]);
        self.keys.push(key, charge)?;
        charge.extend(&mut self.blocks, &[*block])?;
        charge.extend(&mut self.hashed, &[hashed])?;
        self.values.push(value, charge)
    }

    fn get(&self, index: usize) -> Option<file::Version<'_>> {
        let (key, bytes) = (self.keys.get(index)?, self.values.get(index)?);
        let value = self.hashed.get(index)?.map(|hashed| StorageBytes { hashed, bytes });
        Some(file::Version { key, block: *self.blocks.get(index)?, value })
    }

    const fn len(&self) -> usize {
        self.blocks.len()
    }

    /// The bytes of the keys and values.
    const fn bytes(&self) -> usize {
        self.keys.bytes() + self.values.bytes()
    }
}

/// What a scan answers one request.
#[derive(Debug, Default, Decode, Encode)]
pub struct Delivery {
    /// The writes read; none for a scan that only counts them.
    pub versions: Versions,
    /// How many stored rows were read.
    pub read: u64,
    /// What each file read cost.
    pub reads: Reads,
    /// The node's scan while it has blocks left to read.
    pub rest: Option<Handle>,
}

/// What a read of `entry` in `blocks` asks the store for.
pub(crate) fn requested(entry: &Entry, blocks: Blocks) -> Requested {
    Requested { entries: BTreeSet::from([entry.clone()]), blocks }
}

/// Stateless chronological scan position holding no open file cursor or pinned view between pages.
pub(crate) struct Scan {
    storage: file::Storage,
    /// The blocks still to read; `position` is in the first range of them.
    blocks: BlockSet,
    direction: Direction,
    /// None where the scan reads every key of its entry.
    prefixes: Option<Arc<[Vec<u8>]>>,
    wanted: Wanted,
    position: Option<import::cursor::Position>,
    /// Holds the bytes of the position.
    retained: Charge,
}

impl Scan {
    pub(crate) fn new(
        storage: file::Storage,
        blocks: BlockSet,
        direction: Direction,
        prefixes: Vec<Vec<u8>>,
        wanted: Wanted,
        retained: Charge,
    ) -> Self {
        let (file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = &storage;
        let whole = prefixes.iter().any(|prefix| prefix == entry.prefix());
        let prefixes = if whole { None } else { Some(Arc::from(prefixes)) };
        Self { storage, blocks, direction, prefixes, wanted, position: None, retained }
    }

    /// Whether no block is left to read.
    pub(crate) fn ended(&self) -> bool {
        self.blocks.is_empty()
    }

    /// What the blocks still to read ask the store for.
    pub(crate) fn input(&self) -> Requested {
        let (file::Storage::Changes(entry) | file::Storage::Snapshot(entry)) = &self.storage;
        requested(entry, self.blocks.hull())
    }

    /// Reads one range after the other while the request has room for more rows.
    pub(crate) fn visit(
        &mut self,
        history: &import::History,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Result<Delivery, Failure> {
        let mut delivery = Delivery::default();
        // Bound: each pass but the last ends one of the finite ranges.
        while self.room(&delivery, limit).is_some() {
            let Some((range, mut cursor)) = self.open(history)? else { break };
            self.read(&range, &mut cursor, limit, budget, charge, &mut delivery)?;
            charge.extend(&mut delivery.reads, cursor.counters())?;
            let next = cursor.into_position();
            self.retained.resize(next.bytes())?;
            if !next.is_done() {
                self.position = Some(next);
                break;
            }
            let _ = self.blocks.take(usize::MAX, &range, self.direction);
            self.position = None;
        }
        Ok(delivery)
    }

    /// The cursor over the next range, or `None` past the last one.
    fn open(
        &self,
        history: &import::History,
    ) -> Result<Option<(Blocks, import::cursor::Rows)>, Failure> {
        let Some(range) = self.blocks.first_range(self.direction) else { return Ok(None) };
        let mut cursor = history.scan(&file::Kind::Storage(self.storage.clone()), range.clone())?;
        cursor.select_reverse(self.direction)?;
        if let Some(prefixes) = &self.prefixes {
            cursor.restrict_prefixes(Arc::clone(prefixes))?;
        }
        if let Some(position) = self.position.clone() {
            cursor.resume(position)?;
        }
        Ok(Some((range, cursor)))
    }

    /// How many of the `limit` rows a request asks for `delivery` still takes.
    fn room(&self, delivery: &Delivery, limit: NonZeroU32) -> Option<NonZeroUsize> {
        let taken = match self.wanted {
            Wanted::Count => usize::try_from(delivery.read).expect("a row count fits memory"),
            Wanted::Rows => delivery.versions.len(),
        };
        let left = NonZeroUsize::new(size(limit).get().saturating_sub(taken));
        left.filter(|_| delivery.versions.bytes() < crate::table::BATCH_BYTES)
    }

    /// Reads rows of `range` into `delivery` while it has room, and once in the last range.
    fn read(
        &self,
        range: &Blocks,
        cursor: &mut import::cursor::Rows,
        limit: NonZeroU32,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        delivery: &mut Delivery,
    ) -> Result<(), Failure> {
        let last = self.blocks.hull() == *range;
        let pass = Mutex::new(budget.charge(0)?);
        let mut output = budget.charge(0)?;
        // Bound: each pass takes rows of the finite range.
        while let Some(room) = self.room(delivery, limit) {
            let more = match self.wanted {
                Wanted::Count => {
                    let count = cursor.count_storage(
                        charge,
                        &|bytes| Ok(pass.lock().resize(bytes)?),
                        Some(&|| budget.active()),
                        room,
                    )?;
                    delivery.read += rows_read(count.unwrap_or(0));
                    count.is_some()
                }
                Wanted::Rows => cursor.visit(
                    charge,
                    &|bytes| Ok(pass.lock().resize(bytes)?),
                    Some(&|| budget.active()),
                    room,
                    &mut |rows, count| {
                        delivery.read += rows_read(count);
                        for row in rows {
                            delivery.versions.push(&row?, &mut output)?;
                        }
                        Ok(())
                    },
                )?,
            };
            if last || !more {
                break;
            }
        }
        charge.absorb(output);
        Ok(())
    }
}

fn rows_read(count: usize) -> u64 {
    u64::try_from(count).expect("a row count fits u64")
}

struct PostingSeek {
    prefix: Vec<u8>,
    direction: Direction,
    /// The blocks still to read; `position` is in the first range of them.
    blocks: BlockSet,
    position: Option<import::CandidatePosition>,
    request: usize,
    /// Holds the `request` bytes of this seek and those of its position.
    charge: Charge,
}

/// Stateless lookup postings position holding no open index or pinned view between pages.
pub(crate) struct Postings {
    entry: Entry,
    occurrence: Occurrence,
    blocks: BlockSet,
    direction: Direction,
    seek: Option<PostingSeek>,
}

impl Postings {
    pub(crate) const fn new(
        entry: Entry,
        occurrence: Occurrence,
        blocks: BlockSet,
        direction: Direction,
    ) -> Self {
        Self { entry, occurrence, blocks, direction, seek: None }
    }

    pub(crate) fn open(
        &self,
        view: &ReadView,
        head: &Finalized,
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<import::Index, Failure> {
        let (index, _) = view.prepare_lookup(
            head,
            self.entry.clone(),
            self.occurrence,
            self.blocks.hull(),
            direction,
            budget,
        )?;
        Ok(index)
    }

    pub(crate) fn declarations(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        block: u32,
        charge: &mut Charge,
    ) -> Result<import::LookupDeclarations, Failure> {
        Ok(self.open(view, head, self.direction, budget)?.declarations(block, charge)?)
    }

    pub(crate) fn source_names(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(Blocks, Arc<shukuzo_store::code::declared::Definition>), Failure> {
        Ok(self.open(view, head, self.direction, budget)?.source_names(block, charge)?)
    }

    /// The blocks left to read, without the groups of them that hold no posting.
    pub(crate) fn groups(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        charge: &mut Charge,
    ) -> Answer<Groups> {
        let seek = self.seek.as_ref().ok_or(Failure::InvalidHandle)?;
        let index = self.open(view, head, self.direction, budget)?;
        let mut groups = Vec::new();
        let mut read = 0;
        for range in seek.blocks.ranges() {
            let mut cursor =
                index.cursor_in(range, &seek.prefix, Direction::Forward, usize::MAX, charge)?;
            // Bound: each pass takes one group of the range.
            while let Some(group) = cursor.group(&index, charge) {
                if groups.len() == groups.capacity() {
                    let extra = groups.capacity().max(16);
                    charge.reserve(&mut groups, extra)?;
                }
                groups.push(group?);
            }
            read += cursor.read_bytes();
        }
        Ok((groups.into_iter().collect(), read))
    }

    pub(crate) fn seek(
        &mut self,
        prefix: Vec<u8>,
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<(), Failure> {
        let request = prefix.capacity() + self.blocks.encoded_size();
        let charge = budget.charge(request)?;
        self.seek = Some(PostingSeek {
            prefix,
            direction,
            blocks: self.blocks.clone(),
            position: None,
            request,
            charge,
        });
        Ok(())
    }

    pub(crate) fn next(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<NextPostings> {
        let mut rows = Vec::new();
        let mut bytes: usize = 0;
        let read = self.page(view, head, budget, charge, |cursor, index, charge| {
            // Bound: each pass adds a row to the request or ends the range.
            while rows.len() < size(limit).get() && bytes < crate::table::BATCH_BYTES {
                let Some(found) = cursor.advance(index, charge) else { return Ok(true) };
                let (row, held) = found?;
                let continues = cursor.continues();
                bytes = bytes.saturating_add(held.bytes());
                charge.absorb(held);
                charge.reserve(&mut rows, 1)?;
                rows.push((row, continues));
            }
            Ok(false)
        })?;
        Ok((rows, read))
    }

    pub(crate) fn ordinals(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<NextOrdinals> {
        let mut rows = Vec::new();
        let read = self.page(view, head, budget, charge, |cursor, index, charge| {
            // Bound: each pass adds a posting to the request or ends the range.
            while rows.len() < size(limit).get() {
                let Some(posting) = cursor.posting(index, charge) else { return Ok(true) };
                charge.extend(&mut rows, &[posting?])?;
            }
            Ok(false)
        })?;
        Ok((rows, read))
    }

    /// How many postings are left, up to `limit`.
    pub(crate) fn count(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Count> {
        let mut count = 0;
        let read = self.page(view, head, budget, charge, |cursor, index, charge| {
            // Bound: each pass counts a posting of the request or ends the range.
            while count < limit.get() {
                let Some(posting) = cursor.posting(index, charge) else { return Ok(true) };
                let _ = posting?;
                count += 1;
            }
            Ok(false)
        })?;
        Ok((count, read))
    }

    /// Calls `read` with a cursor over one range after the other, while it answers that it read
    /// the range to its end. Answers the bytes read.
    fn page<
        F: FnMut(&mut import::Candidates, &import::Index, &mut Charge) -> Result<bool, Failure>,
    >(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        mut read: F,
    ) -> Result<u64, Failure> {
        let Some(current) = &self.seek else { return Err(Failure::InvalidHandle) };
        let mut bytes_read = 0;
        if current.blocks.is_empty() {
            return Ok(bytes_read);
        }
        let index = self.open(view, head, current.direction, budget)?;
        let seek = self.seek.as_mut().expect("the cursor has a seek position");
        // Bound: each pass but the last ends one of the finite ranges.
        while let Some(range) = seek.blocks.first_range(seek.direction) {
            let mut cursor =
                index.cursor_in(range.clone(), &seek.prefix, seek.direction, usize::MAX, charge)?;
            if let Some(position) = seek.position.clone() {
                cursor.resume(position)?;
            }
            let ended = read(&mut cursor, &index, charge)?;
            bytes_read += cursor.read_bytes();
            if ended {
                let _ = seek.blocks.take(usize::MAX, &range, seek.direction);
                seek.position = None;
                continue;
            }
            let next = cursor.into_position();
            seek.charge.resize(seek.request + next.bytes())?;
            seek.position = Some(next);
            break;
        }
        Ok(bytes_read)
    }
}

pub(crate) fn headers(
    source: &import::Blocks,
    ranges: Vec<Blocks>,
    direction: Direction,
    charge: &mut Charge,
) -> Answer<BlockHeaders> {
    let mut encoded = Vec::new();
    let mut reads = file::Reads::default();
    let mut position = 0;
    for range in ranges {
        for step in source.headers(range, direction, import::HeaderProof::Omit, Some(&mut reads)) {
            import::check_batch(charge, position)?;
            position += 1;
            let (row, _held) = step?;
            charge.reserve(&mut encoded, 1)?;
            charge.grow(row.encoded.capacity())?;
            encoded.push(row.encoded);
        }
    }
    Ok((encoded, (reads.requested_bytes, reads.unit_decodes, reads.logical_decodes)))
}
