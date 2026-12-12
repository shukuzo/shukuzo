use crate::error::external;
use crate::history::native::{Counters, Reads, Rows, add_reads, exhausted};
use crate::history::{HistoryTable, Input, Read};
use core::iter::Peekable;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Row;
use shukuzo_store::import::{History, LatestSource};
use std::sync::Arc;

struct LatestRows<S> {
    _memory: Arc<MemoryReservation>,
    _recipe_memory: MemoryReservation,
    _prefix_memory: MemoryReservation,
    _sources: Vec<LatestSource>,
    scan: S,
    tagged: Peekable<std::vec::IntoIter<(usize, Row)>>,
    grouping: MemoryReservation,
    source: Arc<HistoryTable>,
    counters: Option<Counters>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl<S: Iterator<Item = (Result<Vec<Row>, shukuzo_store::StoreError>, Reads)>> LatestRows<S> {
    fn tag(&self, rows: Vec<Row>) -> Result<Peekable<std::vec::IntoIter<(usize, Row)>>> {
        let mut next = Vec::with_capacity(rows.len());
        for row in rows {
            let found = self.source.inputs.iter().position(|input| matches!(&input.read, Read::Latest { blocks, history: _, entry: _, sources: _, absent: _, _allocation: _ } if blocks.contains(&row.block)));
            let Some(index) = found else { return Err(outside()) };
            next.push((index, row));
        }
        next.sort_unstable_by_key(|(index, _)| *index);
        Ok(next.into_iter().peekable())
    }

    fn advance(&mut self) -> Result<Option<(usize, Vec<Row>)>> {
        loop {
            if !(self.active)() {
                return Ok(None);
            }
            if let Some((index, row)) = self.tagged.next() {
                let mut rows = Vec::with_capacity(1 + self.tagged.len());
                rows.push(row);
                while let Some((_, later)) = self.tagged.next_if(|(next, _)| *next == index) {
                    rows.push(later);
                }
                return Ok(Some((index, rows)));
            }
            self.tagged = Vec::new().into_iter().peekable();
            let _ = self.grouping.free();
            let Some((rows, reads)) = self.scan.next() else { return Ok(None) };
            for shukuzo_store::import::cursor::FileReads {
                file: _,
                bytes,
                payloads,
                metadata,
                cached,
            } in reads
            {
                if let Some(counters) = &self.counters {
                    add_reads(&counters.reads, &[bytes, payloads, metadata, cached])?;
                }
            }
            let rows = rows.map_err(external("latest history"))?;
            if let Some(counters) = &self.counters {
                counters.rows.add(rows.len());
            }
            if rows.is_empty() {
                continue;
            }
            let row_bytes = size_of::<(usize, Row)>() + size_of::<Row>();
            let bytes = rows.len().checked_mul(row_bytes);
            let Some(bytes) = bytes else { return Err(exhausted("latest grouping overflow")) };
            self.grouping.try_grow(bytes)?;
            self.tagged = self.tag(rows)?;
        }
    }
}

impl<S: Iterator<Item = (Result<Vec<Row>, shukuzo_store::StoreError>, Reads)>> Iterator
    for LatestRows<S>
{
    type Item = Result<(usize, Vec<Row>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

fn outside() -> DataFusionError {
    DataFusionError::Execution(String::from(
        "a native winner is outside its selected metadata windows",
    ))
}

fn recipes(
    inputs: &[Input],
    history: &Arc<History>,
    entry: &Entry,
    recipe_memory: &MemoryReservation,
) -> Result<Vec<LatestSource>> {
    let count = inputs
        .iter()
        .map(|input| match &input.read {
            Read::Latest {
                sources,
                history: _,
                entry: _,
                blocks: _,
                absent: _,
                _allocation: _,
            } => sources.len(),
            Read::Point {
                history: _,
                sources: _,
                entry: _,
                block: _,
                prefix: _,
                exact: _,
                provenance: _,
                _inputs: _,
            }
            | Read::File { view: _, kind: _, blocks: _, _allocation: _ }
            | Read::Indexed { postings: _, bodies: _, blocks: _ } => 0,
        })
        .sum::<usize>();
    let entry_bytes = match entry {
        Entry::Main(shukuzo_core::merkle::Key::Short(key)) | Entry::Child(key) => key.len(),
        Entry::Main(_) | Entry::Extrinsics | Entry::Index(_) => 0,
    };
    let bytes = count.checked_mul(size_of::<LatestSource>() + 2 * entry_bytes);
    let Some(bytes) = bytes else { return Err(exhausted("latest source recipe overflow")) };
    recipe_memory.try_grow(bytes)?;
    let mut sources = Vec::with_capacity(count);
    for input in inputs {
        let Input {
            typed: window_typed,
            read:
                Read::Latest {
                    sources: recipes,
                    blocks,
                    history: _,
                    entry: _,
                    absent: _,
                    _allocation: _,
                },
        } = input
        else {
            unreachable!("a latest scan contains only selected-history recipes");
        };
        for (kind, physical) in recipes {
            if let Some(window) = window_typed {
                let _ = history
                    .declaration(entry, &window.declared.identity, physical)
                    .map_err(external("latest history"))?;
            }
            sources.push(LatestSource {
                kind: kind.clone(),
                physical: physical.clone(),
                window: blocks.clone(),
            });
        }
    }
    Ok(sources)
}

pub(crate) fn rows(
    source: Arc<HistoryTable>,
    context: &TaskContext,
    batch_size: core::num::NonZeroUsize,
    counters: Option<Counters>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<Rows> {
    let inputs = &source.inputs;
    let Some(Input {
        typed,
        read: Read::Latest { history, entry, absent, blocks: _, sources: _, _allocation: _ },
    }) = inputs.first()
    else {
        return Ok(Box::new(core::iter::empty()));
    };
    let memory =
        Arc::new(MemoryConsumer::new("latest history inputs").register(context.memory_pool()));
    let charge = crate::table::charge(Arc::clone(&memory))?;
    let recipe_memory = memory.new_empty();
    let sources = recipes(inputs, history, entry, &recipe_memory)?;
    let prefix_memory = memory.new_empty();
    let prefix_len = match entry {
        Entry::Main(key) => key.bytes().len(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => 0,
    } + match typed {
        Some(typed) => typed.prefix.len(),
        None => 0,
    };
    prefix_memory.try_grow(prefix_len)?;
    let mut prefix = Vec::with_capacity(prefix_len);
    if let Entry::Main(key) = entry {
        prefix.extend_from_slice(key.bytes());
    }
    if let Some(typed) = typed {
        prefix.extend_from_slice(&typed.prefix);
    }
    let cancelled = Arc::clone(&active);
    let scan = history
        .storage_rows(
            entry,
            &sources,
            prefix,
            absent,
            batch_size.get(),
            8 * 1024 * 1024,
            charge,
            move || !cancelled(),
        )
        .map_err(external("latest history"))?;
    let grouping = memory.new_empty();
    Ok(Box::new(LatestRows {
        _memory: memory,
        _recipe_memory: recipe_memory,
        _prefix_memory: prefix_memory,
        _sources: sources,
        scan,
        tagged: Vec::new().into_iter().peekable(),
        grouping,
        source,
        counters,
        active,
    }))
}
