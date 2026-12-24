//! Batch deliveries from stateless node-side cursor positions.

use core::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use parity_scale_codec::{Decode, Encode, Input, Output};
use parking_lot::Mutex;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::Entry;
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{self, Direction, Occurrence, Requested};
use shukuzo_store::{ReadView, file};

use crate::boundary::{
    Answer, BlockHeaders, Blocks, Count, Extrinsics, Failure, NextOrdinals, NextPostings, Reads,
    Visit,
};

pub(crate) fn size(rows: NonZeroU32) -> NonZeroUsize {
    NonZeroUsize::try_from(rows).expect("all block counts fit usize")
}

/// A native key, block and optional (hashed, bytes) value. A deletion has no value.
#[derive(Debug, Decode, Encode)]
pub struct Version {
    /// Storage key.
    pub key: Vec<u8>,
    /// Block of the write.
    pub block: u32,
    /// Whether the value is hashed, and its bytes.
    pub value: Option<(bool, Vec<u8>)>,
}

const _: () = assert!(size_of::<Version>() <= 64, "one version fits a cache line");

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
    blocks: Blocks,
    direction: Direction,
    prefix: Option<Vec<u8>>,
    position: Option<import::cursor::Position>,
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
            retained: charge.split(0),
            source: charge,
        }
    }

    pub(crate) fn open(
        &self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
    ) -> Result<import::cursor::Rows, Failure> {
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
        Ok(cursor)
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
                Progress { read: 0, reads: Vec::new(), continued: false },
            ));
        }
        let mut cursor = self.open(view, head, budget)?;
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
                let most = rows.size_hint().1.expect("a visit's rows come from a slice");
                output_charge.reserve(&mut versions, most)?;
                for row in rows {
                    let row = row?;
                    let value_len = match &row.value {
                        Some(value) => value.bytes.len(),
                        None => 0,
                    };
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
        drop(pass_charge);
        charge.absorb(output_charge);
        let reads = self.finish(cursor, charge)?;
        Ok((Batch(versions), Progress { read, reads, continued }))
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
            return Ok((None, Vec::new()));
        }
        let mut cursor = self.open(view, head, budget)?;
        let pass_charge = Mutex::new(budget.charge(0)?);
        let count = cursor.count_storage(
            charge,
            &|bytes| Ok(pass_charge.lock().resize(bytes)?),
            Some(&|| self.source.active()),
            size(limit),
        )?;
        drop(pass_charge);
        let reads = self.finish(cursor, charge)?;
        let count = count.map(|rows| u64::try_from(rows).expect("row count fits u64"));
        Ok((count, reads))
    }

    fn finish(
        &mut self,
        cursor: import::cursor::Rows,
        charge: &mut Charge,
    ) -> Result<Reads, Failure> {
        let mut reads = Vec::new();
        charge.reserve(&mut reads, cursor.counters().len())?;
        reads.extend_from_slice(cursor.counters());
        let next = cursor.into_position();
        self.retained.resize(next.bytes())?;
        self.position = Some(next);
        Ok(reads)
    }
}

struct PostingSeek {
    prefix: Vec<u8>,
    direction: Direction,
    position: Option<import::CandidatePosition>,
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
        direction: Direction,
        budget: &Arc<Budget>,
    ) -> Result<import::Index, Failure> {
        let (index, _) = view.prepare_lookup(
            head,
            self.entry.clone(),
            self.occurrence,
            self.blocks.clone(),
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
        let charge = budget.charge(prefix.capacity())?;
        self.seek = Some(PostingSeek { prefix, direction, position: None, charge });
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
        let (rows, read) = self.page(view, head, budget, charge, |cursor, index, charge| {
            let mut rows = Vec::new();
            let mut bytes: usize = 0;
            for _ in 0..limit.get() {
                if bytes >= crate::table::BATCH_BYTES {
                    break;
                }
                let Some(found) = cursor.advance(index, charge) else { break };
                let (row, held) = found?;
                let continues = cursor.continues();
                bytes = bytes.saturating_add(held.bytes());
                charge.absorb(held);
                charge.reserve(&mut rows, 1)?;
                rows.push((row, continues));
            }
            Ok(rows)
        })?;
        Ok((Batch(rows), read))
    }

    pub(crate) fn ordinals(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        limit: NonZeroU32,
        charge: &mut Charge,
    ) -> Answer<NextOrdinals> {
        self.page(view, head, budget, charge, |cursor, index, charge| {
            let mut rows = Vec::new();
            for _ in 0..limit.get() {
                let Some(posting) = cursor.posting(index, charge) else { break };
                crate::table::push(&mut rows, posting?, charge)?;
            }
            Ok(rows)
        })
    }

    fn page<
        T: Default,
        F: FnOnce(&mut import::Candidates, &import::Index, &mut Charge) -> Result<T, Failure>,
    >(
        &mut self,
        view: &ReadView,
        head: &Finalized,
        budget: &Arc<Budget>,
        charge: &mut Charge,
        read: F,
    ) -> Result<(T, u64), Failure> {
        let Some(current) = &self.seek else { return Err(Failure::InvalidHandle) };
        if current.position.as_ref().is_some_and(import::CandidatePosition::is_done) {
            return Ok((T::default(), 0));
        }
        let index = self.open(view, head, current.direction, budget)?;
        let seek = self.seek.as_mut().expect("the cursor has a seek position");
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
        let rows = read(&mut cursor, &index, charge)?;
        let bytes_read = cursor.read_bytes();
        let next = cursor.into_position();
        drop(index);
        seek.charge.resize(seek.prefix.capacity() + next.bytes())?;
        seek.position = Some(next);
        Ok((rows, bytes_read))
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
            if encoded.len() > values.capacity() - values.len() {
                let additional = encoded.len().max(values.capacity());
                charge.reserve(&mut values, additional)?;
            }
            values.extend_from_slice(encoded);
            lengths.push(
                found.map(|value| u32::try_from(value.len()).expect("an extrinsic fits a block")),
            );
        }
    }
    Ok((lengths, values, reads.requested_bytes))
}
