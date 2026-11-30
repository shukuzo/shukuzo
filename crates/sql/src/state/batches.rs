use crate::state::differences::Changes;
use crate::state::intervals::{Intervals, Ranges};
use crate::state::{Batches, Counters, Output, StateTable, trie};
use arrow::array::RecordBatch;
use core::ops::{Range, RangeBounds};
use datafusion::common::Result;
use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
use shukuzo_core::merkle::Entry;
use std::sync::Arc;

struct EntryRows {
    trie: Vec<u8>,
    rows: Rows,
}

enum Rows {
    Intervals(Box<Intervals>),
    Changes(Box<Changes>),
}

/// One execution of a fold: what it reads, the reservation its reads grow, and what it counts.
pub(crate) struct Execution {
    /// The fold executed.
    pub source: StateTable,
    /// Every version of each entry is read by just this execution.
    pub entries: Range<usize>,
    /// The reservation the reads of the fold's entries grow.
    pub working: MemoryReservation,
    /// The shared query pool for each input's delivery target.
    pub pool: Arc<dyn MemoryPool>,
    /// What the execution counts.
    pub counters: Arc<Counters>,
}

pub(crate) fn batches(
    execution: Execution,
    batch_size: usize,
    output: Arc<MemoryReservation>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
) -> impl Iterator<Item = Result<RecordBatch>> + Send {
    let mut next_entry = execution.entries.clone();
    let mut entry: Option<EntryRows> = None;
    let mut remaining = execution.source.fetch;
    core::iter::from_fn(move || {
        let _resources_guard = (&execution.source.allocation, &execution.source.selection);
        let _ = output.free();
        if let Some(current) = &mut entry {
            match &mut current.rows {
                Rows::Intervals(intervals) => intervals.release_batch(),
                Rows::Changes(changes) => changes.release_batch(),
            }
        }
        if remaining == Some(0) || !active() {
            return None;
        }
        let result = (|| -> Result<Option<RecordBatch>> {
            let mut batches = Batches {
                output: &execution.source.output,
                schema: &execution.source.schema,
                rows: match remaining {
                    Some(remaining) => batch_size.min(remaining),
                    None => batch_size,
                },
                open: None,
                memory: &output,
                used: 0,
                capacity: 0,
            };
            if !fill(&mut batches, &mut entry, &mut next_entry, &execution, &active)? {
                return Ok(None);
            }
            let answer = batches.flush()?;
            if let Some(batch) = &answer
                && let Some(remaining) = &mut remaining
            {
                *remaining -= batch.num_rows();
            }
            Ok(answer)
        })();
        result.transpose()
    })
}

fn fill(
    batches: &mut Batches<'_>,
    entry: &mut Option<EntryRows>,
    next_entry: &mut Range<usize>,
    execution: &Execution,
    active: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<bool> {
    loop {
        if !active() {
            return Ok(false);
        }
        if let Some(next) = step(entry, batches) {
            next?;
            if batches.ready() {
                return Ok(true);
            }
            continue;
        }
        let selected = select(execution, next_entry, active)?;
        match selected {
            Some(selected) => *entry = Some(selected),
            None => return Ok(true),
        }
    }
}

fn step(entry: &mut Option<EntryRows>, batches: &mut Batches<'_>) -> Option<Result<()>> {
    let current = entry.as_mut()?;
    let next = match &mut current.rows {
        Rows::Intervals(intervals) => match intervals.next(batches.remaining()) {
            Some(Ok(interval)) => Some(batches.interval(
                &current.trie,
                interval.key(),
                interval.from(),
                interval.to(),
                intervals.first(),
                interval.value(),
            )),
            Some(Err(error)) => Some(Err(error)),
            None => None,
        },
        Rows::Changes(changes) => match changes.next() {
            Some(Ok(change)) => {
                Some(batches.change(&current.trie, change.key(), change.old(), change.value()))
            }
            Some(Err(error)) => Some(Err(error)),
            None => None,
        },
    };
    if next.is_none() {
        *entry = None;
    }
    next
}

fn select(
    execution: &Execution,
    next_entry: &mut Range<usize>,
    active: &Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<Option<EntryRows>> {
    let source = &execution.source;
    for at in next_entry {
        let (key, blocks) = source.entries.get(at).expect("the partition indexes the entries");
        let prefix: &[u8] = match key {
            Entry::Main(key) => key.bytes(),
            Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
        };
        if !source.prefix.starts_with(prefix) && !prefix.starts_with(&source.prefix) {
            continue;
        }
        let input_memory = execution.working.new_empty();
        input_memory.try_grow(prefix.len())?;
        let prefix = if source.prefix.len() > prefix.len() {
            Arc::clone(&source.prefix)
        } else {
            Arc::from(prefix)
        };
        let trie = trie(key);
        if !source.child.iter().all(|range| {
            RangeBounds::<[u8]>::contains(
                &(range.low.as_ref().map(AsRef::as_ref), range.high.as_ref().map(AsRef::as_ref)),
                trie.as_slice(),
            )
        }) {
            continue;
        }
        let read = *blocks.start()..=(*blocks.end()).min(source.until);
        if read.is_empty() {
            continue;
        }
        execution.counters.entries.add(1);
        let rows = match &source.output {
            Output::Intervals(_) => {
                input_memory.try_grow(size_of::<Intervals>())?;
                Rows::Intervals(Box::new(Intervals::new(
                    Arc::clone(&source.history),
                    key.clone(),
                    Ranges {
                        hasher: source.hasher,
                        blocks: blocks.clone(),
                        read,
                        counters: Arc::clone(&execution.counters),
                        pool: Arc::clone(&execution.pool),
                    },
                    prefix,
                    input_memory,
                    Arc::clone(active),
                )?))
            }
            Output::Diff => {
                input_memory.try_grow(size_of::<Changes>())?;
                Rows::Changes(Box::new(Changes::new(
                    &source.history,
                    key,
                    Ranges {
                        hasher: source.hasher,
                        blocks: blocks.clone(),
                        read,
                        counters: Arc::clone(&execution.counters),
                        pool: Arc::clone(&execution.pool),
                    },
                    &prefix,
                    input_memory,
                    active,
                )?))
            }
        };
        return Ok(Some(EntryRows { trie, rows }));
    }
    Ok(None)
}
