//! Batch deliveries from stateless node-side cursor positions.

use core::num::{NonZeroU32, NonZeroUsize};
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
    Answer, BlockHeaders, Blocks, Count, Extrinsics, Failure, NextOrdinals, NextPostings, Reads,
    Visit,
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

    /// Adds `row` and returns the bytes of its key and value; `charge` holds what the columns
    /// reserve.
    fn push(&mut self, row: &file::Version<'_>, charge: &mut Charge) -> Result<usize, StoreError> {
        let file::Version { key, block, value } = row;
        let hashed = value.as_ref().map(|value| value.hashed);
        let value = value.as_ref().map(|value| value.bytes).unwrap_or(&[]);
        self.keys.push(key, charge)?;
        charge.extend(&mut self.blocks, &[*block])?;
        charge.extend(&mut self.hashed, &[hashed])?;
        self.values.push(value, charge)?;
        Ok(key.len() + value.len())
    }

    fn get(&self, index: usize) -> Option<file::Version<'_>> {
        let (key, bytes) = (self.keys.get(index)?, self.values.get(index)?);
        let value = self.hashed.get(index)?.map(|hashed| StorageBytes { hashed, bytes });
        Some(file::Version { key, block: *self.blocks.get(index)?, value })
    }

    const fn len(&self) -> usize {
        self.blocks.len()
    }
}

/// The scan position after a delivery.
#[derive(Debug, Decode, Encode)]
pub struct Progress {
    /// Newly retained rows including any pending input.
    pub read: u64,
    /// File counters for this delivery.
    pub reads: Reads,
    /// Whether the cursor delivered a batch.
    pub continued: bool,
}

/// Stateless chronological scan position holding no open file cursor or pinned view between pages.
pub(crate) struct Scan {
    inputs: Vec<Requested>,
    storage: file::Storage,
    /// The blocks still to read; `position` is in the first range of them.
    blocks: BlockSet,
    direction: Direction,
    prefixes: Option<Arc<[Vec<u8>]>>,
    position: Option<import::cursor::Position>,
    request: usize,
    /// Holds the `request` bytes of this scan and those of its position.
    retained: Charge,
}

impl Scan {
    pub(crate) fn new(
        inputs: Vec<Requested>,
        storage: file::Storage,
        blocks: BlockSet,
        direction: Direction,
        prefixes: Option<Arc<[Vec<u8>]>>,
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
    }

    /// The cursor over the next range, or `None` past the last one.
    pub(crate) fn open(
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

    pub(crate) fn visit(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Visit> {
        let pass_charge = Mutex::new(budget.charge(0)?);
        let mut output_charge = budget.charge(0)?;
        let mut versions = Versions::default();
        let mut held: usize = 0;
        let mut read: u64 = 0;
        let mut continued = false;
        let reads = self.deliver(view, head, budget, charge, |cursor, charge| {
            let left = NonZeroUsize::new(size(limit).get() - versions.len());
            let delivered = cursor.visit(
                charge,
                &|bytes| Ok(pass_charge.lock().resize(bytes)?),
                Some(&|| budget.active()),
                left.expect("the request has room"),
                &mut |rows, count| {
                    read += u64::try_from(count).expect("row count fits u64");
                    for row in rows {
                        held += versions.push(&row?, &mut output_charge)?;
                    }
                    Ok(())
                },
            )?;
            continued |= delivered;
            if !delivered {
                return Ok(None);
            }
            let full = held >= crate::table::BATCH_BYTES;
            Ok(Some(if full { 0 } else { size(limit).get() - versions.len() }))
        })?;
        drop(pass_charge);
        charge.absorb(output_charge);
        Ok((versions, Progress { read, reads, continued }))
    }

    pub(crate) fn count(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Count> {
        let pass_charge = Mutex::new(budget.charge(0)?);
        let mut total = None;
        let reads = self.deliver(view, head, budget, charge, |cursor, charge| {
            let count = cursor.count_storage(
                charge,
                &|bytes| Ok(pass_charge.lock().resize(bytes)?),
                Some(&|| budget.active()),
                size(limit),
            )?;
            let Some(count) = count else { return Ok(None) };
            let counted = total.unwrap_or(0) + count;
            total = Some(counted);
            Ok(Some(size(limit).get().saturating_sub(counted)))
        })?;
        drop(pass_charge);
        let total = total.map(|rows| u64::try_from(rows).expect("row count fits u64"));
        Ok((total, reads))
    }

    /// Calls `read` for the deliveries of one range after the other, while it answers that its
    /// request has room for more rows; no answer is a range's end. The last range gives a request
    /// one delivery.
    fn deliver<
        F: FnMut(&mut import::cursor::Rows, &mut Charge) -> Result<Option<usize>, Failure>,
    >(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        mut read: F,
    ) -> Result<Reads, Failure> {
        let mut reads = Vec::new();
        if self.blocks.is_empty() {
            return Ok(reads);
        }
        let history = view.history(head, &self.inputs, Some(budget))?;
        // Bound: each pass but the last ends one of the finite ranges.
        loop {
            let Some((range, mut cursor)) = self.open(&history)? else { break };
            let last = self.blocks.hull() == range;
            let mut room = read(&mut cursor, charge)?;
            // Bound: each pass takes rows of the finite range.
            while !last && room.is_some_and(|room| room > 0) {
                room = read(&mut cursor, charge)?;
            }
            charge.reserve(&mut reads, cursor.counters().len())?;
            reads.extend_from_slice(cursor.counters());
            let next = cursor.into_position();
            self.retained.resize(self.request + next.bytes())?;
            if next.is_done() {
                let _ = self.blocks.take(usize::MAX, &range, self.direction);
                self.position = None;
            } else {
                self.position = Some(next);
            }
            if last || room == Some(0) {
                break;
            }
        }
        Ok(reads)
    }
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

/// The lengths and bytes of the extrinsics at `posted`, each a block and a position in it, up to
/// the block whose extrinsics pass `BATCH_BYTES`; no length for a position past its block's end.
pub(crate) fn extrinsics(
    source: &import::Blocks,
    posted: &[(u32, u32)],
    charge: &mut Charge,
) -> Answer<Extrinsics> {
    let mut reads = file::Reads::default();
    let mut lengths = Vec::new();
    let mut values = Vec::new();
    charge.reserve(&mut lengths, posted.len())?;
    for group in posted.chunk_by(|(left, _), (right, _)| left == right) {
        if values.len() >= crate::table::BATCH_BYTES {
            break;
        }
        let block = group.first().expect("a chunk holds a position").0;
        if !source.blocks().contains(&block) {
            return Err(Failure::MissingHistory(block));
        }
        let mut scratch = charge.split(0);
        let held = source.bodies_batch(
            block..=block,
            Direction::Forward,
            NonZeroUsize::MIN,
            NonZeroUsize::MIN,
            &mut scratch,
            Some(&|| charge.active()),
            Some(&mut reads),
        )?;
        let body = held
            .and_then(|(_, mut bodies)| bodies.remove(&block))
            .ok_or(Failure::MissingHistory(block))?;
        for (_, position) in group {
            let found = usize::try_from(*position).ok().and_then(|at| body.get(at));
            let encoded = found.map(Vec::as_slice).unwrap_or(&[]);
            charge.extend(&mut values, encoded)?;
            lengths.push(
                found.map(|value| u32::try_from(value.len()).expect("an extrinsic fits a block")),
            );
        }
    }
    Ok((lengths, values, reads.requested_bytes))
}
