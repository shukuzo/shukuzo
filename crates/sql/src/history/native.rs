use crate::error::external;
use crate::history::{FileView, Input, Read, Scan, Typed, admit};
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Kind, Row, Storage};
use shukuzo_store::import::{History, cursor};
use std::sync::Arc;

/// Number of read counters of a scan: bytes, payloads, metadata and cached reads.
pub(crate) const READ_COUNTERS: usize = 4;

pub(crate) type Rows = Box<dyn Iterator<Item = Result<(usize, Vec<Row>)>> + Send>;

/// The counters a scan reports: what its reads cost, and the stored rows they returned.
#[derive(Clone)]
pub(crate) struct Counters {
    /// Bytes, payloads, metadata and cached reads.
    pub reads: [Count; READ_COUNTERS],
    /// Stored rows read.
    pub rows: Count,
}

pub(crate) type Reads = Vec<cursor::FileReads>;

pub(crate) fn exhausted(message: &str) -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from(message))
}

pub(crate) fn add_reads(
    counters: &[Count; READ_COUNTERS],
    totals: &[u64; READ_COUNTERS],
) -> Result<()> {
    // reason: the counters and the totals hold four values each.
    for (counter, total) in counters.iter().zip(totals) {
        let Ok(total) = usize::try_from(*total) else { return Err(exhausted("read counter")) };
        counter.add(total);
    }
    Ok(())
}

struct FileRows {
    index: usize,
    workspace: shukuzo_core::memory::Charge,
    memory: MemoryReservation,
    _prefix_memory: MemoryReservation,
    cursor: cursor::Rows,
    counters: Option<Counters>,
    decoded: Option<Count>,
    counted: [u64; READ_COUNTERS],
    pending: std::vec::IntoIter<Row>,
    batch_size: NonZeroUsize,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl FileRows {
    fn count_reads(&mut self) -> Result<()> {
        let Some(counters) = &self.counters else { return Ok(()) };
        let mut totals = [0; READ_COUNTERS];
        for cursor::FileReads { file: _, bytes, payloads, metadata, cached } in self.cursor.reads()
        {
            // reason: both sides hold four values.
            for (total, value) in totals.iter_mut().zip([bytes, payloads, metadata, cached]) {
                *total += value;
            }
        }
        let mut deltas = [0; READ_COUNTERS];
        // reason: every side holds four values.
        for ((delta, total), previous) in deltas.iter_mut().zip(totals).zip(&mut self.counted) {
            *delta = total - *previous;
            *previous = total;
        }
        add_reads(&counters.reads, &deltas)
    }

    fn advance(&mut self) -> Result<Option<(usize, Vec<Row>)>> {
        loop {
            if !(self.active)() {
                return Ok(None);
            }
            let next: Vec<Row> = self.pending.by_ref().take(self.batch_size.get()).collect();
            if !next.is_empty() {
                return Ok(Some((self.index, next)));
            }
            self.pending = Vec::new().into_iter();
            self.memory
                .try_resize(self.cursor.retained_output_bytes().map_err(external("history"))?)?;
            let mut workspace = self.workspace.split(0);
            let rows = self.cursor.read_with(
                &mut workspace,
                &|bytes| {
                    self.memory.try_resize(bytes).map_err(|error| {
                        shukuzo_store::StoreError::MemoryAdmission(Box::new(error))
                    })
                },
                Some(self.active.as_ref()),
            );
            self.count_reads()?;
            let Some(mut rows) = rows.map_err(external("history"))? else { return Ok(None) };
            if let Some(counters) = &self.counters {
                counters.rows.add(rows.len());
            }
            admit(&mut rows, &self.admitting, &self.memory.new_empty())?;
            if let Some(decoded) = &self.decoded {
                decoded.add(rows.chunk_by(|row, following| row.block == following.block).count());
            }
            self.pending = rows.into_iter();
        }
    }
}

impl Iterator for FileRows {
    type Item = Result<(usize, Vec<Row>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

struct PointRows<I> {
    index: usize,
    _charge: shukuzo_core::memory::Charge,
    rows: I,
    metrics: Option<ExecutionPlanMetricsSet>,
    counters: Option<Counters>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl<I: Iterator<Item = (Result<Vec<Row>, shukuzo_store::StoreError>, Reads)>> PointRows<I> {
    fn count_reads(&self, reads: Reads) -> Result<()> {
        for cursor::FileReads { file, bytes, payloads, metadata, cached } in reads {
            if let Some(metrics) = &self.metrics {
                MetricBuilder::new(metrics).counter(format!("file=[[{}]]", file.name()), 0).add(1);
            }
            if let Some(counters) = &self.counters {
                add_reads(&counters.reads, &[bytes, payloads, metadata, cached])?;
            }
        }
        Ok(())
    }

    fn advance(&mut self) -> Result<Option<(usize, Vec<Row>)>> {
        loop {
            if !(self.active)() {
                return Ok(None);
            }
            let Some((rows, reads)) = self.rows.next() else { return Ok(None) };
            self.count_reads(reads)?;
            let mut rows = rows.map_err(external("point"))?;
            if let Some(counters) = &self.counters {
                counters.rows.add(rows.len());
            }
            // Authenticated winners keep tombstones until all older versions lose.
            rows.retain(|row| row.payload() != [0]);
            if !rows.is_empty() {
                return Ok(Some((self.index, rows)));
            }
        }
    }
}

impl<I: Iterator<Item = (Result<Vec<Row>, shukuzo_store::StoreError>, Reads)>> Iterator
    for PointRows<I>
{
    type Item = Result<(usize, Vec<Row>)>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

/// What the native reads of one scan's inputs share.
pub(crate) struct Reading<'scan> {
    /// The task whose memory pool the reads charge.
    pub context: &'scan TaskContext,
    /// The scan the reads serve, when a query plans one.
    pub scan: Option<&'scan Scan>,
    /// The read counters the scan reports, when it reports them.
    pub counters: Option<Counters>,
    /// The most rows in one read.
    pub batch_size: NonZeroUsize,
    /// Whether the query still runs.
    pub active: Arc<dyn Fn() -> bool + Send + Sync>,
}

/// The native rows of `input`, the `index`th input of its source, in `blocks` where given.
pub(crate) fn rows(
    index: usize,
    input: &Input,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    blocks: Option<RangeInclusive<u32>>,
    reading: Reading<'_>,
) -> Result<Rows> {
    let typed = &input.typed;
    match &input.read {
        Read::Latest { history: _, entry: _, blocks: _, sources: _, absent: _, _allocation: _ } => {
            // reason: the latest reader merges all selected metadata windows together.
            unreachable!("latest inputs use the native selected-history fold")
        }
        Read::File { view, kind, blocks: input_blocks, _allocation: _ } => file_rows(
            &FileInput { index, view, kind, typed },
            input_blocks,
            blocks,
            admitting,
            reading,
        ),
        Read::Point {
            history,
            sources,
            entry,
            block,
            prefix,
            exact,
            provenance,
            _allocation: _,
            _inputs: _,
        } => point_rows(
            index,
            history.as_ref(),
            sources.as_ref(),
            &PointKey { entry, block: *block, prefix, exact: *exact, provenance: *provenance },
            reading,
        ),
    }
}

struct FileInput<'input> {
    index: usize,
    view: &'input FileView,
    kind: &'input Storage,
    typed: &'input Option<Typed>,
}

struct PointKey<'key> {
    entry: &'key Entry,
    block: u32,
    prefix: &'key Vec<u8>,
    exact: bool,
    provenance: shukuzo_store::availability::Provenance,
}

fn file_rows(
    file: &FileInput<'_>,
    input_blocks: &RangeInclusive<u32>,
    blocks: Option<RangeInclusive<u32>>,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    reading: Reading<'_>,
) -> Result<Rows> {
    let FileInput { index, view, kind, typed } = *file;
    let Reading { context, scan, counters, batch_size, active } = reading;
    let blocks = match blocks {
        Some(blocks) => {
            let start = (*input_blocks.start()).max(*blocks.start());
            let end = (*input_blocks.end()).min(*blocks.end());
            if start > end {
                return Ok(Box::new(core::iter::empty()));
            }
            start..=end
        }
        None => input_blocks.clone(),
    };
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
    if let Some(typed) = typed
        && (typed.storage.is_some() || typed.extrinsics.is_some())
    {
        let _ = view
            .history
            .declaration(entry, &typed.metadata, &blocks)
            .map_err(external("history"))?;
    }
    let memory = MemoryConsumer::new("history input").register(context.memory_pool());
    let prefix_memory = memory.new_empty();
    let selected = match &view.index {
        Some(prepared) => prepared.scan(kind, blocks, 0),
        None => view.history.scan(&Kind::Storage(kind.clone()), blocks, 0),
    };
    let mut cursor = selected.map_err(external("history"))?;
    let direction =
        scan.map(|scan| scan.reverse).unwrap_or(shukuzo_store::import::Direction::Forward);
    cursor.select_reverse(direction).map_err(external("history"))?;
    if let Some(prefix) = scan.and_then(|scan| scan.prefix.as_ref()) {
        prefix_memory.try_grow(prefix.0.len())?;
        cursor.restrict_prefix(prefix.0.clone()).map_err(external("history"))?;
    } else if let Some(typed) = typed {
        let mut prefix = match entry {
            Entry::Main(key) => Vec::from(key.bytes()),
            Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => Vec::new(),
        };
        prefix.extend_from_slice(&typed.prefix);
        cursor.restrict_prefix(prefix).map_err(external("history"))?;
    }
    let decoded = scan.map(|scan| MetricBuilder::new(&scan.metrics).counter("blocks_decoded", 0));
    Ok(Box::new(FileRows {
        index,
        workspace: crate::table::charge(Arc::new(memory.new_empty()))?,
        memory,
        _prefix_memory: prefix_memory,
        cursor,
        counters,
        decoded,
        counted: [0; READ_COUNTERS],
        pending: Vec::new().into_iter(),
        batch_size,
        admitting,
        active,
    }))
}

fn point_rows(
    index: usize,
    history: Option<&Arc<History>>,
    sources: Option<&Arc<shukuzo_store::availability::Sources>>,
    key: &PointKey<'_>,
    reading: Reading<'_>,
) -> Result<Rows> {
    let PointKey { entry, block, prefix, exact, provenance } = *key;
    let Reading { context, scan, counters, batch_size, active } = reading;
    let memory =
        Arc::new(MemoryConsumer::new("point native inputs").register(context.memory_pool()));
    let mut charge = crate::table::charge(memory)?;
    // reason: planning either proves one complete key's source or captures its entry.
    let rows = match (sources, history) {
        (Some(sources), _) => {
            let (row, reads) = sources.row(prefix, provenance, &mut charge);
            either::Either::Left(core::iter::once((row.map(Vec::from_iter), reads)))
        }
        (None, Some(history)) if exact => {
            let (row, reads) = history.point_row(entry, block, prefix, provenance, &mut charge);
            either::Either::Left(core::iter::once((row.map(Vec::from_iter), reads)))
        }
        (None, Some(history)) => either::Either::Right(
            history
                .point_rows(
                    entry.clone(),
                    block,
                    prefix.clone(),
                    batch_size.get(),
                    8 * 1024 * 1024,
                    provenance,
                    charge.split(0),
                )
                .map_err(external("point"))?,
        ),
        (None, None) => {
            // reason: point construction supplies a proven source or captured history.
            unreachable!("a point input proves or captures")
        }
    };
    Ok(Box::new(PointRows {
        index,
        _charge: charge,
        rows,
        metrics: scan.map(|scan| scan.metrics.clone()),
        counters,
        active,
    }))
}
