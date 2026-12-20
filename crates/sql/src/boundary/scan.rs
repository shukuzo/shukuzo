//! Batch deliveries from stateless node-side cursor positions.

use core::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, EncodeLike, Input, Output};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::{ReadView, StoreError, file};

use crate::boundary::{
    Answer, BlockBodies, BlockHeaders, Blocks, Count, Failure, NextPostings, Reads, Visit,
};

pub(crate) fn size(rows: NonZeroU32) -> NonZeroUsize {
    NonZeroUsize::try_from(rows).expect("all block counts fit usize")
}

/// A native key, block and optional (hashed, bytes) value. A deletion has no value.
#[derive(Debug, Decode, Encode)]
pub struct Version<Bytes> {
    /// Storage key.
    pub key: Bytes,
    /// Block of the write.
    pub block: u32,
    /// Whether the value is hashed, and its bytes.
    pub value: Option<(bool, Bytes)>,
}

impl EncodeLike<Version<Vec<u8>>> for Version<&[u8]> {}

const _: () = assert!(size_of::<Version<Vec<u8>>>() <= 64, "one version fits a cache line");

/// A sequence whose length is known only when the store finishes its pass.
#[derive(Debug)]
pub struct Batch<T>(
    /// All rows in delivery order.
    pub Vec<T>,
);

impl<T: Decode> Decode for Batch<T> {
    fn decode<I: Input>(input: &mut I) -> Result<Self, parity_scale_codec::Error> {
        let mut rows = Vec::new();
        // Bound: each row consumes at least its presence byte.
        while let Some(row) = Option::decode(input)? {
            rows.push(row);
        }
        Ok(Self(rows))
    }
}

impl<T: Encode> Encode for Batch<T> {
    fn encode_to<O: Output + ?Sized>(&self, dest: &mut O) {
        for row in &self.0 {
            Some(row).encode_to(dest);
        }
        None::<T>.encode_to(dest);
    }
}

/// The scan position after a delivery.
#[derive(Debug, Decode, Encode)]
pub struct Progress<Files> {
    /// Newly retained rows including any pending input.
    pub read: u64,
    /// File counters through this delivery.
    pub reads: Files,
    /// Whether the cursor delivered a batch.
    pub continued: bool,
}

impl EncodeLike<Progress<Reads>> for Progress<&[import::cursor::FileReads]> {}

/// Stateless chronological scan position holding no open file cursor or pinned view between pages.
pub(crate) struct Scan {
    inputs: Vec<Requested>,
    storage: file::Storage,
    blocks: Blocks,
    direction: Direction,
    prefix: Option<Vec<u8>>,
    position: Option<import::cursor::Position>,
    reads: Reads,
    retained: Charge,
    source: Charge,
}

impl Scan {
    pub(crate) fn new(
        inputs: Vec<Requested>,
        storage: file::Storage,
        blocks: Blocks,
        direction: Direction,
        prefix: Option<Vec<u8>>,
        mut charge: Charge,
    ) -> Self {
        Self {
            inputs,
            storage,
            blocks,
            direction,
            prefix,
            position: None,
            reads: Vec::new(),
            retained: charge.split(0),
            source: charge,
        }
    }

    pub(crate) fn visit(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Visit> {
        if self.position.as_ref().is_some_and(import::cursor::Position::is_done) {
            return Ok((
                Batch(Vec::new()),
                Progress { read: 0, reads: self.reads.clone(), continued: false },
            ));
        }
        let history = view.history(head, &self.inputs, Some(budget))?;
        let mut cursor =
            history.scan(&file::Kind::Storage(self.storage.clone()), self.blocks.clone())?;
        cursor.select_reverse(self.direction)?;
        if let Some(prefix) = &self.prefix {
            cursor.restrict_prefix(prefix.clone())?;
        }
        if let Some(position) = self.position.clone() {
            cursor.resume(position)?;
        }
        let pass_charge = Mutex::new(budget.charge(0)?);
        let mut output_charge = budget.charge(0)?;
        let mut versions = Vec::new();
        let mut read: u64 = 0;
        let continued = cursor.visit(
            charge,
            &|bytes| Ok(pass_charge.lock().resize(bytes)?),
            Some(&|| self.source.active()),
            size(limit),
            &mut |rows, count| {
                read = u64::try_from(count).expect("row count fits u64");
                for row in rows {
                    let row = row?;
                    let value_len = match &row.value {
                        Some(value) => value.bytes.len(),
                        None => 0,
                    };
                    output_charge.reserve(&mut versions, 1)?;
                    let mut key = Vec::new();
                    output_charge.reserve(&mut key, row.key.len())?;
                    key.extend_from_slice(row.key);
                    let value = match row.value {
                        Some(value) => {
                            let mut bytes = Vec::new();
                            output_charge.reserve(&mut bytes, value_len)?;
                            bytes.extend_from_slice(value.bytes);
                            Some((value.hashed, bytes))
                        }
                        None => None,
                    };
                    versions.push(Version { key, block: row.block, value });
                }
                Ok(())
            },
        )?;
        self.record_reads(cursor.counters());
        let next = cursor.into_position();
        drop(history);
        drop(pass_charge);
        charge.absorb(output_charge);
        self.update_position(next)?;
        Ok((Batch(versions), Progress { read, reads: self.reads.clone(), continued }))
    }

    pub(crate) fn count(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<Count> {
        if self.position.as_ref().is_some_and(import::cursor::Position::is_done) {
            return Ok((None, self.reads.clone()));
        }
        let history = view.history(head, &self.inputs, Some(budget))?;
        let mut cursor =
            history.scan(&file::Kind::Storage(self.storage.clone()), self.blocks.clone())?;
        cursor.select_reverse(self.direction)?;
        if let Some(prefix) = &self.prefix {
            cursor.restrict_prefix(prefix.clone())?;
        }
        if let Some(position) = self.position.clone() {
            cursor.resume(position)?;
        }
        let pass_charge = Mutex::new(budget.charge(0)?);
        let count = cursor.count_storage(
            charge,
            &|bytes| Ok(pass_charge.lock().resize(bytes)?),
            Some(&|| self.source.active()),
            size(limit),
        )?;
        self.record_reads(cursor.counters());
        let next = cursor.into_position();
        drop(history);
        drop(pass_charge);
        self.update_position(next)?;
        let count = count.map(|rows| u64::try_from(rows).expect("row count fits u64"));
        Ok((count, self.reads.clone()))
    }

    fn record_reads(&mut self, counters: &[import::cursor::FileReads]) {
        for counter in counters {
            if let Some(existing) = self.reads.iter_mut().find(|row| row.file == counter.file) {
                existing.bytes += counter.bytes;
                existing.payloads += counter.payloads;
                existing.metadata += counter.metadata;
                existing.cached += counter.cached;
            } else {
                self.reads.push(*counter);
            }
        }
    }

    fn update_position(&mut self, next: import::cursor::Position) -> Result<(), Failure> {
        let bytes = next
            .bytes()
            .checked_add(self.reads.capacity() * size_of::<import::cursor::FileReads>())
            .ok_or(StoreError::SizeOverflow)?;
        self.retained.resize(bytes)?;
        self.position = Some(next);
        Ok(())
    }
}

struct PostingSeek {
    prefix: Vec<u8>,
    direction: Direction,
    position: Option<import::CandidatePosition>,
    counted_bytes: u64,
    charge: Charge,
}

/// Stateless lookup postings position holding no open index or pinned view between pages.
pub(crate) struct Postings {
    entry: Entry,
    occurrence: Occurrence,
    blocks: Blocks,
    direction: Direction,
    seek: Option<PostingSeek>,
}

impl Postings {
    pub(crate) const fn new(
        entry: Entry,
        occurrence: Occurrence,
        blocks: Blocks,
        direction: Direction,
    ) -> Self {
        Self { entry, occurrence, blocks, direction, seek: None }
    }

    pub(crate) fn open(
        &self,
        view: &ReadView,
        head: &Finalized,
        blocks: Blocks,
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<import::Index, Failure> {
        let (index, _) = view.prepare_lookup(
            head,
            self.entry.clone(),
            self.occurrence,
            blocks,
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
        let index = self.open(view, head, self.blocks.clone(), self.direction, budget)?;
        let declarations = index.declarations(block, charge)?;
        drop(index);
        Ok(declarations)
    }

    pub(crate) fn source_names(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        block: u32,
        charge: &mut Charge,
    ) -> Result<(Blocks, Arc<shukuzo_store::code::declared::Definition>), Failure> {
        let index = self.open(view, head, self.blocks.clone(), self.direction, budget)?;
        let names = index.source_names(block, charge)?;
        drop(index);
        Ok(names)
    }

    pub(crate) fn seek(
        &mut self,
        prefix: Vec<u8>,
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<(), Failure> {
        let charge = budget.charge(prefix.capacity())?;
        self.seek =
            Some(PostingSeek { prefix, direction, position: None, counted_bytes: 0, charge });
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
        let Some(seek) = self.seek.as_mut() else { return Err(Failure::InvalidHandle) };
        if seek.position.as_ref().is_some_and(import::CandidatePosition::is_done) {
            return Ok((Batch(Vec::new()), seek.counted_bytes));
        }
        let (index, _) = view.prepare_lookup(
            head,
            self.entry.clone(),
            self.occurrence,
            self.blocks.clone(),
            seek.direction,
            budget,
        )?;
        let mut cursor = index.cursor_in(
            self.blocks.clone(),
            &seek.prefix,
            seek.direction,
            usize::MAX,
            charge,
        )?;
        if let Some(position) = seek.position.clone() {
            cursor.resume(position)?;
        }
        let mut rows = Vec::new();
        let mut bytes: usize = 0;
        for _ in 0..limit.get() {
            if bytes >= crate::table::BATCH_BYTES {
                break;
            }
            let Some(found) = cursor.advance(&index, charge) else { break };
            let (row, held) = found?;
            let continues = cursor.continues();
            bytes = bytes.saturating_add(held.bytes());
            charge.absorb(held);
            charge.reserve(&mut rows, 1)?;
            rows.push((row, continues));
        }
        seek.counted_bytes = seek.counted_bytes.saturating_add(cursor.read_bytes());
        let next = cursor.into_position();
        drop(index);
        seek.charge.resize(seek.prefix.capacity() + next.bytes())?;
        seek.position = Some(next);
        Ok((Batch(rows), seek.counted_bytes))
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
    Ok((Batch(encoded), (reads.requested_bytes, reads.unit_decodes, reads.logical_decodes)))
}

pub(crate) fn bodies(
    source: &import::Blocks,
    blocks: Vec<u32>,
    charge: &mut Charge,
) -> Answer<BlockBodies> {
    let mut reads = file::Reads::default();
    let mut result = Vec::new();
    charge.reserve(&mut result, blocks.len())?;
    for block in blocks {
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
        let body = match held {
            Some((_, mut map)) => {
                charge.absorb(scratch);
                map.remove(&block)
            }
            None => None,
        };
        result.push(body);
    }
    Ok((result, reads.requested_bytes))
}
