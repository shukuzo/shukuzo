use crate::error::{SqlError, external};
use crate::history;
use crate::state::read::{Read, Window};
use crate::state::{Column, Counters, Keys, Latest, payload_len};
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::SeedableRandomState;
use shukuzo_store::file::Version;
use shukuzo_store::import::History;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

pub(crate) struct Interval {
    key: Arc<[u8]>,
    from: u32,
    to: u64,
    value: Option<Box<[u8]>>,
}

const _: () = assert!(size_of::<Interval>() == 48);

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
    Read(Box<Read>),
    Remaining(std::vec::IntoIter<(Arc<[u8]>, Latest)>),
    Complete,
}

pub(crate) struct Intervals {
    input: Input,
    fold: Fold,
    end: u64,
    read_end: u32,
    _allocation: Arc<Charge>,
}

struct Fold {
    keys: Keys,
    /// Whether the scan outputs values; without them the fold keeps only their presence.
    values: bool,
    first: u32,
    pending: VecDeque<Interval>,
    slots: MemoryReservation,
    payload: MemoryReservation,
    released: usize,
    working: MemoryReservation,
}

/// The blocks an entry's state relation answers, and the part of them its read covers.
pub(crate) struct Ranges {
    /// The state for storage-key lookups.
    pub hasher: SeedableRandomState,
    /// The blocks the relation answers for the entry.
    pub blocks: RangeInclusive<u32>,
    /// The blocks read: those of `blocks` through the last block the fold reads.
    pub read: RangeInclusive<u32>,
    /// What the read counts.
    pub counters: Arc<Counters>,
}

impl Intervals {
    pub(crate) const fn first(&self) -> u32 {
        self.fold.first
    }

    pub(crate) fn new(
        history: Arc<History>,
        entry: Entry,
        ranges: Ranges,
        prefix: Arc<[u8]>,
        columns: &[Column],
        working: MemoryReservation,
        active: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self> {
        let Ranges { blocks, read, counters, hasher } = ranges;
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
        let latest = HashMap::with_hasher(hasher);
        Ok(Self {
            input: Input::Read(Box::new(input)),
            fold: Fold {
                keys: Keys { latest, absent },
                values: columns.contains(&Column::Value),
                first,
                pending: VecDeque::new(),
                slots: working.new_empty(),
                payload,
                released: 0,
                working,
            },
            end,
            read_end,
            _allocation: allocation,
        })
    }

    pub(crate) fn release_batch(&mut self) {
        self.fold.release();
    }

    fn advance(&mut self, rows: usize) -> Result<Option<Interval>> {
        let page = usize::try_from(shukuzo_store::file::PAGE_ROWS).expect("a page fits usize");
        let limit = NonZeroUsize::new((rows / 2).clamp(1, page)).expect("the window is nonempty");
        loop {
            if let Some(interval) = self.fold.pending.pop_front() {
                self.fold.released += payload_len(interval.value());
                return Ok(Some(interval));
            }
            match &mut self.input {
                Input::Read(read) => {
                    if !self.fold.visit(read, limit)? {
                        self.input = self.remaining()?;
                    }
                }
                Input::Remaining(remaining) => {
                    let Some((key, latest)) = remaining.next() else {
                        self.input = Input::Complete;
                        continue;
                    };
                    self.fold.finish_key(key, latest, self.read_end, self.end)?;
                }
                Input::Complete => return Ok(None),
            }
        }
    }

    fn remaining(&mut self) -> Result<Input> {
        if u64::from(self.read_end) + 1 < self.end
            && self.fold.keys.absent.first().is_none_or(|point| *point > self.read_end)
        {
            return Ok(Input::Complete);
        }
        let count = self.fold.keys.latest.len();
        let bytes = count * size_of::<(Arc<[u8]>, Latest)>();
        self.fold.working.try_grow(bytes)?;
        let mut rows = Vec::new();
        if let Err(error) = rows.try_reserve_exact(count) {
            self.fold.working.shrink(bytes);
            return Err(external("state")(SqlError::ReserveRows(error)));
        }
        rows.extend(core::mem::take(&mut self.fold.keys.latest));
        rows.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        Ok(Input::Remaining(rows.into_iter()))
    }

    pub(crate) fn next(&mut self, rows: usize) -> Option<Result<Interval>> {
        self.advance(rows).transpose()
    }
}

impl Fold {
    fn append(
        pending: &mut VecDeque<Interval>,
        first: u32,
        key: Arc<[u8]>,
        from: u32,
        to: u64,
        value: Option<Box<[u8]>>,
    ) -> usize {
        if to <= u64::from(first) {
            return payload_len(value.as_deref());
        }
        pending.push_back(Interval { key, from, to, value });
        0
    }

    /// An absence boundary and a write can close two intervals for one key.
    fn reserve_intervals(queue: &mut VecDeque<Interval>, slots: &MemoryReservation) -> Result<()> {
        let needed = queue.len() + 2;
        if needed <= queue.capacity() {
            return Ok(());
        }
        let Some(capacity) = needed.checked_next_power_of_two() else { return Err(overflow()) };
        let Some(bytes) = capacity.checked_mul(size_of::<Interval>()) else {
            return Err(overflow());
        };
        slots.try_resize(bytes)?;
        queue
            .try_reserve_exact(capacity - queue.len())
            .map_err(|error| external("state")(SqlError::ReserveRows(error)))?;
        Ok(())
    }

    fn release(&mut self) {
        if self.released > 0 {
            self.payload.shrink(core::mem::take(&mut self.released));
        }
    }

    fn visit(&mut self, read: &mut Read, limit: NonZeroUsize) -> Result<bool> {
        self.release();
        read.visit(limit, |versions| {
            for version in versions {
                self.write(&version.map_err(external("state"))?)?;
            }
            Ok(())
        })
    }

    fn write(&mut self, version: &Version<'_>) -> Result<()> {
        let value = version.value.map(|value| if self.values { value.bytes } else { &[][..] });
        self.keys.admit(1, version.key.len() + payload_len(value), &self.payload, &self.working)?;
        Self::reserve_intervals(&mut self.pending, &self.slots)?;
        let unused = self.keys.step(version.key, version.block, value, |key, from, to, held| {
            self.released +=
                Self::append(&mut self.pending, self.first, key, from, u64::from(to), held);
        });
        self.released += unused;
        Ok(())
    }

    fn finish_key(
        &mut self,
        key: Arc<[u8]>,
        mut latest: Latest,
        read_end: u32,
        end: u64,
    ) -> Result<()> {
        Self::reserve_intervals(&mut self.pending, &self.slots)?;
        if latest.value.is_some()
            && let Some(point) = self
                .keys
                .absent
                .get(self.keys.absent.partition_point(|point| *point <= latest.block))
                .filter(|point| **point <= read_end && u64::from(**point) < end)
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
        if u64::from(read_end) + 1 == end {
            self.released +=
                Self::append(&mut self.pending, self.first, key, latest.block, end, latest.value);
        } else {
            self.released += payload_len(latest.value.as_deref());
        }
        Ok(())
    }
}

fn overflow() -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from("state interval allocation overflow"))
}
