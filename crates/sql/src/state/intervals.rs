use crate::error::{SqlError, external};
use crate::history;
use crate::state::read::{Batch, Read, Window};
use crate::state::{Counters, Keys, Latest, payload_len};
use core::ops::RangeInclusive;
use datafusion::common::Result;
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::History;
use std::collections::HashMap;
use std::sync::Arc;

pub(crate) struct Interval {
    key: Arc<[u8]>,
    from: u32,
    to: u64,
    value: Option<Box<[u8]>>,
}

impl Interval {
    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    pub(crate) const fn from(&self) -> u32 {
        self.from
    }

    pub(crate) const fn to(&self) -> u64 {
        self.to
    }

    pub(crate) fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }
}

enum Input {
    Read { read: Box<Read>, batch: Option<Batch> },
    Remaining(std::vec::IntoIter<(Arc<[u8]>, Latest)>),
    Complete,
}

pub(crate) struct Intervals {
    input: Input,
    keys: Keys,
    first: u32,
    end: u64,
    read_end: u32,
    pending: [Option<Interval>; 2],
    payload: MemoryReservation,
    released: usize,
    working: MemoryReservation,
    _allocation: Arc<Charge>,
}

/// The blocks an entry's state relation answers, and the part of them its read covers.
pub(crate) struct Ranges {
    /// The blocks the relation answers for the entry.
    pub blocks: RangeInclusive<u32>,
    /// The blocks read: those of `blocks` through the last block the fold reads.
    pub read: RangeInclusive<u32>,
    /// What the read counts.
    pub counters: Arc<Counters>,
}

impl Intervals {
    pub(crate) const fn first(&self) -> u32 {
        self.first
    }

    pub(crate) fn new(
        history: Arc<History>,
        entry: Entry,
        ranges: Ranges,
        prefix: Arc<[u8]>,
        working: MemoryReservation,
        active: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self> {
        let Ranges { blocks, read, counters } = ranges;
        let mut sources = history::sources(&history, &entry, read.clone(), 0)?;
        let allocation = Arc::clone(&sources.allocation);
        let absent = core::mem::take(&mut sources.absent);
        let payload = working.new_empty();
        let first = *blocks.start();
        let end = u64::from(*blocks.end()) + 1;
        let read_end = *read.end();
        let input = Read::new(
            history,
            entry,
            sources,
            Window { blocks: read, from: 0, prefix, counters },
            working.new_empty(),
            active,
        )?;
        let latest = HashMap::default();
        Ok(Self {
            input: Input::Read { read: Box::new(input), batch: None },
            keys: Keys { latest, absent },
            first,
            end,
            read_end,
            pending: [None, None],
            payload,
            released: 0,
            working,
            _allocation: allocation,
        })
    }

    fn append(
        pending: &mut [Option<Interval>; 2],
        first: u32,
        key: Arc<[u8]>,
        from: u32,
        to: u64,
        value: Option<Box<[u8]>>,
    ) -> usize {
        if to <= u64::from(first) {
            return payload_len(value.as_deref());
        }
        let interval = Some(Interval { key, from, to, value });
        match pending {
            [slot @ None, _] | [Some(_), slot @ None] => *slot = interval,
            [Some(_), Some(_)] => unreachable!("one transition emits at most two intervals"),
        }
        0
    }

    fn take_row(
        batch: &mut Batch,
        keys: &mut Keys,
        pending: &mut [Option<Interval>; 2],
        released: &mut usize,
        first: u32,
    ) {
        let at = batch.take();
        let (key, block, value) = batch.row(at);
        if !batch.blocks().contains(&block) {
            *released += key.len() + payload_len(value);
            return;
        }
        let unused = keys.step(key, block, value, |key, from, to, held| {
            *released += Self::append(pending, first, key, from, u64::from(to), held);
        });
        *released += unused;
    }

    pub(crate) fn release_batch(&mut self) {
        if self.released > 0 {
            self.payload.shrink(core::mem::take(&mut self.released));
        }
    }

    fn advance(&mut self) -> Result<Option<Interval>> {
        loop {
            let [front, back] = &mut self.pending;
            if let Some(interval) = core::mem::replace(front, back.take()) {
                self.released += payload_len(interval.value());
                return Ok(Some(interval));
            }
            let pending = &mut self.pending;
            let released = &mut self.released;
            let first = self.first;
            match &mut self.input {
                Input::Read { read, batch } => {
                    if let Some(batch) = batch
                        && !batch.is_drained()
                    {
                        Self::take_row(batch, &mut self.keys, pending, released, first);
                        continue;
                    }
                    *batch = None;
                    if *released > 0 {
                        self.payload.shrink(core::mem::take(released));
                    }
                    match read.next_batch()? {
                        Some(next) => {
                            self.keys.admit(
                                next.len(),
                                next.payload_bytes(),
                                &self.payload,
                                &self.working,
                            )?;
                            *batch = Some(next);
                        }
                        None => self.input = self.remaining()?,
                    }
                }
                Input::Remaining(rows) => {
                    let Some((key, latest)) = rows.next() else {
                        self.input = Input::Complete;
                        continue;
                    };
                    self.drain(key, latest);
                }
                Input::Complete => return Ok(None),
            }
        }
    }

    fn remaining(&mut self) -> Result<Input> {
        if u64::from(self.read_end) + 1 < self.end
            && self.keys.absent.first().is_none_or(|point| *point > self.read_end)
        {
            return Ok(Input::Complete);
        }
        let count = self.keys.latest.len();
        let bytes = count * size_of::<(Arc<[u8]>, Latest)>();
        self.working.try_grow(bytes)?;
        let mut rows = Vec::new();
        if let Err(error) = rows.try_reserve_exact(count) {
            self.working.shrink(bytes);
            return Err(external("state")(SqlError::ReserveRows(error)));
        }
        rows.extend(core::mem::take(&mut self.keys.latest));
        rows.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(Input::Remaining(rows.into_iter()))
    }

    fn drain(&mut self, key: Arc<[u8]>, mut latest: Latest) {
        if latest.value.is_some()
            && let Some(point) = self
                .keys
                .absent
                .get(self.keys.absent.partition_point(|point| *point <= latest.block))
                .filter(|point| **point <= self.read_end && u64::from(**point) < self.end)
        {
            let (from, value) = latest.transition(*point, None);
            self.released += Self::append(
                &mut self.pending,
                self.first,
                Arc::clone(&key),
                from,
                u64::from(*point),
                value,
            );
        }
        if u64::from(self.read_end) + 1 == self.end {
            self.released += Self::append(
                &mut self.pending,
                self.first,
                key,
                latest.block,
                self.end,
                latest.value,
            );
        } else {
            self.released += payload_len(latest.value.as_deref());
        }
    }
}

impl Iterator for Intervals {
    type Item = Result<Interval>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}
