use crate::error::external;
use crate::history::Inputs;
use crate::state::Counters;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::common::Result;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool, MemoryReservation};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::file::{Kind, Storage, Version};
use shukuzo_store::import::cursor::Rows;
use shukuzo_store::import::{BATCH_BYTES, History};
use std::sync::Arc;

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
    pool: Arc<dyn MemoryPool>,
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
    /// The query pool supplying the limit for each read's target.
    pub pool: Arc<dyn MemoryPool>,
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
        let Window { blocks, from, prefix, counters, pool } = window;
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
            pool,
            _slots: slots,
            _allocation: sources.allocation,
            active,
        })
    }

    /// Visits a bounded group of checked versions through the held cursor.
    pub(crate) fn visit(
        &mut self,
        limit: NonZeroUsize,
        mut receive: impl for<'row> FnMut(
            &mut dyn Iterator<Item = core::result::Result<Version<'row>, StoreError>>,
        ) -> Result<()>,
    ) -> Result<bool> {
        while (self.active)() {
            if self.current.is_none() {
                self.current = self.open()?;
            }
            let Some(current) = &mut self.current else { break };
            let retained = current.rows.retained_output_bytes().map_err(external("state"))?;
            self.memory.try_resize(retained)?;
            let bytes = match self.pool.memory_limit() {
                MemoryLimit::Finite(capacity) => capacity.saturating_sub(self.pool.reserved()) / 2,
                MemoryLimit::Infinite | MemoryLimit::Unknown => BATCH_BYTES,
            };
            let mut result = Ok(());
            let active = self.active.as_ref();
            let visited = current.rows.visit_storage(
                &mut self.workspace,
                &|amount| reserve(&self.memory, amount),
                Some(active),
                (limit, bytes.min(BATCH_BYTES)),
                &mut |rows, _| {
                    let mut delivered = 0;
                    let mut versions = rows.filter_map(|row| {
                        checked(row, &self.entry, &current.blocks, &mut delivered)
                    });
                    result = receive(&mut versions);
                    self.counters.rows.add(delivered);
                    if result.is_err() { Err(StoreError::QueryClosed) } else { Ok(()) }
                },
            );
            result?;
            if visited.map_err(external("state"))? {
                return Ok(true);
            }
            for read in current.rows.reads() {
                self.counters.files.add(1);
                self.counters.payloads.add(count(read.payloads));
                self.counters.cached.add(count(read.cached));
            }
            self.current = None;
            let _ = self.memory.free();
        }
        Ok(false)
    }

    fn open(&mut self) -> Result<Option<Current>> {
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
            .scan(&Kind::Storage(kind), blocks.clone(), 0)
            .map_err(external("state"))?;
        rows.restrict_prefix(Vec::from(&*self.prefix)).map_err(external("state"))?;
        Ok(Some(Current { rows, blocks }))
    }
}

fn checked<'row>(
    row: core::result::Result<Version<'row>, StoreError>,
    entry: &Entry,
    blocks: &RangeInclusive<u32>,
    delivered: &mut usize,
) -> Option<core::result::Result<Version<'row>, StoreError>> {
    *delivered += 1;
    let row = match row {
        Ok(row) => row,
        Err(error) => return Some(Err(error)),
    };
    if let Entry::Main(prefix) = entry
        && !row.key.starts_with(prefix.bytes())
    {
        return Some(Err(StoreError::UnexpectedKey));
    }
    if blocks.contains(&row.block) { Some(Ok(row)) } else { None }
}

fn reserve(memory: &MemoryReservation, bytes: usize) -> core::result::Result<(), StoreError> {
    memory.try_resize(bytes).map_err(|error| StoreError::MemoryAdmission(Box::new(error)))
}

/// `value` as a metric's count.
fn count(value: u64) -> usize {
    usize::try_from(value).expect("a read count fits the address space")
}
