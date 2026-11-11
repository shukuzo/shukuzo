use crate::error::external;
use crate::history::Inputs;
use crate::state::{Counters, payload_len};
use core::ops::RangeInclusive;
use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::file::{self, Kind, Row, Storage};
use shukuzo_store::import::History;
use shukuzo_store::import::cursor::Rows;
use std::sync::Arc;

pub(crate) struct Batch {
    rows: Vec<Row>,
    blocks: RangeInclusive<u32>,
    next: usize,
    payload: usize,
}

impl Batch {
    fn new(rows: Vec<Row>, blocks: RangeInclusive<u32>, entry: &Entry) -> Result<Self, StoreError> {
        if let Entry::Main(prefix) = entry
            && rows.iter().any(|row| !row.key().starts_with(prefix.bytes()))
        {
            return Err(StoreError::UnexpectedKey);
        }
        let mut payload = 0;
        for row in &rows {
            let value = file::storage(row.payload())?.map(|value| value.bytes);
            payload += row.key().len() + payload_len(value);
        }
        Ok(Self { rows, blocks, next: 0, payload })
    }

    pub(crate) fn rows(&self) -> impl Iterator<Item = (&[u8], u32, Option<&[u8]>)> {
        self.rows.iter().map(storage_row)
    }

    pub(crate) const fn len(&self) -> usize {
        self.rows.len()
    }

    pub(crate) const fn blocks(&self) -> &RangeInclusive<u32> {
        &self.blocks
    }

    pub(crate) const fn payload_bytes(&self) -> usize {
        self.payload
    }

    pub(crate) fn is_drained(&self) -> bool {
        self.next >= self.rows.len()
    }

    pub(crate) const fn take(&mut self) -> usize {
        let index = self.next;
        self.next += 1;
        index
    }

    pub(crate) fn row(&self, index: usize) -> (&[u8], u32, Option<&[u8]>) {
        storage_row(self.rows.get(index).expect("the batch has a next row"))
    }
}

fn storage_row(row: &Row) -> (&[u8], u32, Option<&[u8]>) {
    let value = file::storage(row.payload()).expect("the batch validates each stored value");
    (row.key(), row.block, value.map(|value| value.bytes))
}

struct Current {
    rows: Rows,
    blocks: RangeInclusive<u32>,
}

pub(crate) struct Read {
    history: Arc<History>,
    entry: Entry,
    inputs: Box<dyn Iterator<Item = (Storage, RangeInclusive<u32>)> + Send>,
    counters: Arc<Counters>,
    current: Option<Current>,
    prefix: Arc<[u8]>,
    _prefix: MemoryReservation,
    workspace: Charge,
    memory: MemoryReservation,
    _slots: MemoryReservation,
    _allocation: Arc<Charge>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

/// The part of an entry's sources a read covers.
pub(crate) struct Window {
    /// The blocks the sources are read through, ending at the last block read.
    pub blocks: RangeInclusive<u32>,
    /// The first block read.
    pub from: u32,
    /// The prefix of the keys read.
    pub prefix: Arc<[u8]>,
    /// What the read counts.
    pub counters: Arc<Counters>,
}

impl Read {
    pub(crate) fn new(
        history: Arc<History>,
        entry: Entry,
        mut sources: Inputs,
        window: Window,
        memory: MemoryReservation,
        active: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self> {
        let Window { blocks, from, prefix, counters } = window;
        for (files, _) in &mut sources.files {
            files.sort_unstable_by_key(|file| *file.blocks.start());
        }
        let end = *blocks.end();
        let inputs = sources
            .files
            .into_iter()
            .flat_map(move |(files, first)| {
                files
                    .into_iter()
                    .map(move |file| {
                        (
                            first.max(from).max(*file.blocks.start())..=end.min(*file.blocks.end()),
                            file.kind,
                        )
                    })
                    .filter(|(range, _)| !range.is_empty())
                    .map(|(range, kind)| (kind, range))
            })
            .chain(sources.open.into_iter().filter_map({
                let entry = entry.clone();
                move |first| {
                    let range = first.max(from)..=end;
                    if !range.is_empty() {
                        Some((Storage::Changes(entry.clone()), range))
                    } else {
                        None
                    }
                }
            }));
        let prefix_memory = memory.new_empty();
        prefix_memory.try_grow(prefix.len())?;
        let slots = memory.new_empty();
        slots.try_grow(size_of::<Self>() + size_of_val(&inputs))?;
        Ok(Self {
            history,
            entry,
            inputs: Box::new(inputs),
            counters,
            current: None,
            prefix,
            _prefix: prefix_memory,
            workspace: crate::table::charge(Arc::new(memory.new_empty()))?,
            memory,
            _slots: slots,
            _allocation: sources.allocation,
            active,
        })
    }

    pub(crate) fn next_batch(&mut self) -> Result<Option<Batch>> {
        loop {
            if !(self.active)() {
                return Ok(None);
            }
            if let Some(current) = &mut self.current {
                let mut workspace = self.workspace.split(0);
                let rows = current
                    .rows
                    .read_with(
                        &mut workspace,
                        &|bytes| {
                            self.memory
                                .try_resize(bytes)
                                .map_err(|error| StoreError::MemoryAdmission(Box::new(error)))
                        },
                        Some(&|| (self.active)()),
                    )
                    .map_err(external("state"))?;
                if let Some(rows) = rows {
                    self.counters.rows.add(rows.len());
                    let batch = Batch::new(rows, current.blocks.clone(), &self.entry)
                        .map_err(external("state"))?;
                    return Ok(Some(batch));
                }
                for read in current.rows.reads() {
                    self.counters.files.add(1);
                    self.counters.payloads.add(count(read.payloads));
                    self.counters.cached.add(count(read.cached));
                }
                self.current = None;
                let _ = self.memory.free();
            }
            let Some((kind, blocks)) = self.inputs.next() else { return Ok(None) };
            match kind {
                Storage::Changes(_) => self.counters.changes.add(1),
                Storage::Snapshot(_) => self.counters.snapshots.add(1),
            }
            self.counters.last_block.set_max(
                usize::try_from(*blocks.end()).expect("a block number fits the address space"),
            );
            let mut rows = self
                .history
                .scan(&Kind::Storage(kind.clone()), blocks.clone(), 0)
                .map_err(external("state"))?;
            rows.restrict_prefix(Vec::from(&*self.prefix)).map_err(external("state"))?;
            self.current = Some(Current { rows, blocks });
        }
    }
}

/// `value` as a metric's count.
fn count(value: u64) -> usize {
    usize::try_from(value).expect("a read count fits the address space")
}
