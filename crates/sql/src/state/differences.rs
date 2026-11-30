use crate::error::external;
use crate::history;
use crate::history::Inputs;
use crate::state::intervals::Ranges;
use crate::state::read::{Read, Window};
use crate::state::{payload_len, reserve};
use core::num::NonZeroUsize;
use core::ops::{ControlFlow, RangeInclusive};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::History;
use std::collections::HashMap;
use std::sync::Arc;

struct Written {
    /// The block of the key's last write, or the first block for a key only held there.
    block: u32,
    /// The value its last write leaves; none for a key only held at the first block.
    value: Option<Box<[u8]>>,
    /// The value at the first block, once resolved.
    old: Predecessor,
}

impl Written {
    fn replace(
        &mut self,
        block: u32,
        value: Option<&[u8]>,
        working: &MemoryReservation,
    ) -> Result<()> {
        match (self.value.as_deref_mut(), value) {
            (Some(held), Some(value)) if held.len() == value.len() => {
                // reason: equal lengths make both sides end together.
                for (destination, byte) in held.iter_mut().zip(value) {
                    *destination = *byte;
                }
            }
            (held, value) => {
                working.try_grow(payload_len(value))?;
                let released = payload_len(held.as_deref());
                self.value = value.map(Box::from);
                working.shrink(released);
            }
        }
        self.block = block;
        Ok(())
    }
}

enum Predecessor {
    Pending,
    Found(Option<Box<[u8]>>),
}

pub(crate) struct Change {
    key: Box<[u8]>,
    old: Option<Box<[u8]>>,
    value: Option<Box<[u8]>>,
}

impl Change {
    pub(crate) fn key(&self) -> &[u8] {
        &self.key
    }

    pub(crate) fn old(&self) -> Option<&[u8]> {
        self.old.as_deref()
    }

    pub(crate) fn value(&self) -> Option<&[u8]> {
        self.value.as_deref()
    }
}

pub(crate) struct Changes {
    rows: std::vec::IntoIter<(Box<[u8]>, Written)>,
    absent: Vec<u32>,
    last: u32,
    working: MemoryReservation,
    released: usize,
    _allocation: Arc<Charge>,
}

impl Changes {
    pub(crate) fn new(
        history: &Arc<History>,
        entry: &Entry,
        ranges: Ranges,
        prefix: &Arc<[u8]>,
        working: MemoryReservation,
        active: &Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Self> {
        let Ranges { blocks, read: read_blocks, counters, pool } = ranges;
        let first = *blocks.start();
        let last = *read_blocks.end();
        let mut sources = open(history, entry, read_blocks.clone(), first, &working)?;
        let allocation = Arc::clone(&sources.allocation);
        let absent = core::mem::take(&mut sources.absent);
        let read = Read::new(
            Arc::clone(history),
            entry.clone(),
            sources,
            Window {
                blocks: read_blocks,
                from: first + 1,
                prefix: Arc::clone(prefix),
                counters,
                pool,
            },
            working.new_empty(),
            Arc::clone(active),
        )?;
        #[expect(
            clippy::disallowed_methods,
            reason = "keys are collected by lookup and sorted before predecessor reads"
        )]
        let mut written = HashMap::<Box<[u8]>, Written>::new();
        collect(read, &mut written, &working)?;
        // reason: an inventory-proven empty entry ends every value it held without writing its keys.
        if absent.iter().any(|point| (first + 1..=last).contains(point)) {
            hold_first(history, entry, first, prefix, &mut written, &working, active)?;
        }
        working.try_grow(written.len() * size_of::<(Box<[u8]>, Written)>())?;
        let mut ordered = Vec::with_capacity(written.len());
        ordered.extend(written);
        ordered.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
        let mut predecessor = crate::table::charge(Arc::new(working.new_empty()))?;
        resolve(history, entry, first, &mut ordered, &working, &mut predecessor, active)?;
        drop(predecessor);
        Ok(Self {
            rows: ordered.into_iter(),
            absent,
            last,
            working,
            released: 0,
            _allocation: allocation,
        })
    }

    pub(crate) fn release_batch(&mut self) {
        if self.released > 0 {
            self.working.shrink(core::mem::take(&mut self.released));
        }
    }
}

fn open(
    history: &Arc<History>,
    entry: &Entry,
    read_blocks: RangeInclusive<u32>,
    first: u32,
    working: &MemoryReservation,
) -> Result<Inputs> {
    if history.open_blocks().is_some_and(|open| *open.start() <= first + 1) {
        working.try_grow(size_of::<Charge>() + 2 * size_of::<usize>())?;
        Ok(Inputs {
            files: Vec::new(),
            open: Some(first + 1),
            absent: Vec::new(),
            allocation: Arc::new(history::charge(history, 0).map_err(external("state"))?),
        })
    } else {
        history::sources(history, entry, read_blocks, 0)
    }
}

fn collect(
    mut read: Read,
    written: &mut HashMap<Box<[u8]>, Written>,
    working: &MemoryReservation,
) -> Result<()> {
    let limit = NonZeroUsize::new(
        usize::try_from(shukuzo_store::file::PAGE_ROWS).expect("a page size fits usize"),
    )
    .expect("a storage page contains rows");
    while read.visit(limit, |rows| {
        for row in rows {
            let row = row.map_err(external("state"))?;
            let value = row.value.map(|value| value.bytes);
            if let Some(previous) = written.get_mut(row.key) {
                previous.replace(row.block, value, working)?;
            } else {
                working.try_grow(row.key.len() + payload_len(value))?;
                reserve(written, 1, working)?;
                let _ = written.insert(
                    Box::from(row.key),
                    Written {
                        block: row.block,
                        value: value.map(Box::from),
                        old: Predecessor::Pending,
                    },
                );
            }
        }
        Ok(())
    })? {}
    Ok(())
}

fn hold_first(
    history: &Arc<History>,
    entry: &Entry,
    first: u32,
    prefix: &Arc<[u8]>,
    written: &mut HashMap<Box<[u8]>, Written>,
    working: &MemoryReservation,
    active: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<()> {
    let visited = history
        .pairs(entry, first, prefix, |key, value| {
            if !active() {
                return ControlFlow::Break(DataFusionError::Execution(String::from(
                    "query cancelled",
                )));
            }
            let held = if written.contains_key(key) {
                working.try_grow(value.len())
            } else {
                working
                    .try_grow(key.len() + value.len())
                    .and_then(|()| reserve(written, 1, working))
            };
            if let Err(error) = held {
                return ControlFlow::Break(error);
            }
            let old = Predecessor::Found(Some(Box::from(value)));
            match written.get_mut(key) {
                Some(row) => row.old = old,
                None => {
                    let _ =
                        written.insert(Box::from(key), Written { block: first, value: None, old });
                }
            }
            ControlFlow::Continue(())
        })
        .map_err(external("state"))?;
    if let ControlFlow::Break(error) = visited {
        return Err(error);
    }
    Ok(())
}

fn resolve(
    history: &Arc<History>,
    entry: &Entry,
    first: u32,
    written: &mut [(Box<[u8]>, Written)],
    working: &MemoryReservation,
    predecessor: &mut Charge,
    active: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<()> {
    let visited = history
        .values(
            entry,
            first,
            written,
            |row| matches!(row.old, Predecessor::Pending),
            |row, value| {
                if !active() {
                    return ControlFlow::Break(DataFusionError::Execution(String::from(
                        "query cancelled",
                    )));
                }
                if let Err(error) = working.try_grow(payload_len(value)) {
                    return ControlFlow::Break(error);
                }
                row.old = Predecessor::Found(value.map(Box::<[u8]>::from));
                ControlFlow::Continue(())
            },
            predecessor,
        )
        .map_err(external("state"))?;
    if let ControlFlow::Break(error) = visited {
        return Err(error);
    }
    Ok(())
}

impl Iterator for Changes {
    type Item = Result<Change>;

    fn next(&mut self) -> Option<Self::Item> {
        for (key, row) in self.rows.by_ref() {
            // reason: History::values observes every requested predecessor before returning Continue.
            let Predecessor::Found(old) = row.old else {
                unreachable!("every requested key has a native predecessor observation")
            };
            let emptied = self
                .absent
                .get(self.absent.partition_point(|point| *point <= row.block))
                .is_some_and(|point| *point <= self.last);
            let value = if emptied {
                self.released += payload_len(row.value.as_deref());
                None
            } else {
                row.value
            };
            self.released +=
                key.len() + payload_len(old.as_deref()) + payload_len(value.as_deref());
            if old != value {
                return Some(Ok(Change { key, old, value }));
            }
        }
        None
    }
}
