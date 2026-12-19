//! Batch deliveries from node-owned readers.

use core::num::{NonZeroU32, NonZeroUsize};

use parity_scale_codec::{Decode, Encode, EncodeLike, Input, Output};
use parking_lot::Mutex;
use shukuzo_core::memory::Charge;
use shukuzo_store::file;
use shukuzo_store::import::{self, Direction};

use crate::boundary::{
    BlockBodies, BlockHeaders, Blocks, Count, Failure, NextPostings, Reads, Sink, Streamed, Visit,
    sink,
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

pub(crate) struct Scan {
    cursor: import::cursor::Rows,
    retained: Mutex<Charge>,
    source: Charge,
}

impl Scan {
    pub(crate) fn new(cursor: import::cursor::Rows, mut charge: Charge) -> Self {
        Self { cursor, retained: Mutex::new(charge.split(0)), source: charge }
    }

    pub(crate) fn visit<Dest: Output>(
        &mut self,
        limit: NonZeroU32,
        charge: &mut Charge,
        output: &mut Dest,
    ) -> Streamed<Visit> {
        let mut sink = Sink::<Visit, _>::new(output);
        let mut read = 0;
        let continued = self.cursor.visit(
            charge,
            &|bytes| Ok(self.retained.lock().resize(bytes)?),
            Some(&|| self.source.active()),
            size(limit),
            &mut |rows, count| {
                read = u64::try_from(count).expect("row count fits u64");
                for row in rows {
                    let row = row?;
                    let value = row.value.map(|value| (value.hashed, value.bytes));
                    sink.row(Version { key: row.key, block: row.block, value });
                }
                Ok(())
            },
        )?;
        Ok(sink.finish(&Progress { read, reads: self.reads()?, continued }))
    }

    pub(crate) fn count<Dest: Output>(
        &mut self,
        limit: NonZeroU32,
        charge: &mut Charge,
        output: &mut Dest,
    ) -> Streamed<Count> {
        let count = self.cursor.count_storage(
            charge,
            &|bytes| Ok(self.retained.lock().resize(bytes)?),
            Some(&|| self.source.active()),
            size(limit),
        )?;
        let count = count.map(|rows| u64::try_from(rows).expect("row count fits u64"));
        Ok(sink::single(&(count, self.reads()?), output))
    }

    fn reads(&mut self) -> Result<&[import::cursor::FileReads], Failure> {
        self.retained.get_mut().resize(self.cursor.retained_output_bytes()?)?;
        Ok(self.cursor.counters())
    }
}

pub(crate) struct Postings {
    index: import::Index,
    cursor: Option<import::Candidates>,
}

impl Postings {
    pub(crate) const fn new(index: import::Index) -> Self {
        Self { index, cursor: None }
    }

    pub(crate) const fn index(&self) -> &import::Index {
        &self.index
    }

    pub(crate) fn seek(
        &mut self,
        prefix: &[u8],
        direction: Direction,
        charge: &Charge,
    ) -> Result<(), Failure> {
        self.cursor = Some(self.index.cursor_in(
            self.index.blocks(),
            prefix,
            direction,
            usize::MAX,
            charge,
        )?);
        Ok(())
    }

    pub(crate) fn next<Dest: Output>(
        &mut self,
        limit: NonZeroU32,
        charge: &Charge,
        output: &mut Dest,
    ) -> Streamed<NextPostings> {
        let mut sink = Sink::<NextPostings, _>::new(output);
        let cursor = self.cursor.as_mut().ok_or(Failure::InvalidHandle)?;
        let mut bytes: usize = 0;
        for _ in 0..limit.get() {
            if bytes >= crate::table::BATCH_BYTES {
                break;
            }
            let Some(found) = cursor.advance(&self.index, charge) else { break };
            let (row, held) = found?;
            bytes = bytes.saturating_add(held.bytes());
            sink.row(&(row, cursor.continues()));
        }
        Ok(sink.finish(&cursor.read_bytes()))
    }
}

pub(crate) fn headers<Dest: Output>(
    source: &import::Blocks,
    ranges: Vec<Blocks>,
    direction: Direction,
    charge: &Charge,
    output: &mut Dest,
) -> Streamed<BlockHeaders> {
    let mut sink = Sink::<BlockHeaders, _>::new(output);
    let mut reads = file::Reads::default();
    let mut position = 0;
    for range in ranges {
        for step in source.headers(range, direction, import::HeaderProof::Omit, Some(&mut reads)) {
            import::check_batch(charge, position)?;
            position += 1;
            let (row, _held) = step?;
            sink.row(row.encoded);
        }
    }
    Ok(sink.finish(&(reads.requested_bytes, reads.unit_decodes, reads.logical_decodes)))
}

pub(crate) fn bodies<Dest: Output>(
    source: &import::Blocks,
    blocks: Vec<u32>,
    charge: &mut Charge,
    output: &mut Dest,
) -> Streamed<BlockBodies> {
    let mut reads = file::Reads::default();
    let mut sink = Sink::<BlockBodies, _>::new(output);
    sink.start(&sink::count(blocks.len()));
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
        sink.row(held.as_ref().and_then(|(_, bodies)| bodies.get(&block)));
    }
    Ok(sink.finish(&reads.requested_bytes))
}
