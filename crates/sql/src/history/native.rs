use crate::error::external;
use crate::history::{Input, Read, Scan, Typed, admit};
use crate::preparation::overlap;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use shukuzo_core::merkle::Entry;
use shukuzo_store::StoreError;
use shukuzo_store::file::{Kind, Row, Storage, Version};
use shukuzo_store::import::{History, cursor};
use std::sync::Arc;

/// Number of read counters of a scan: bytes, payloads, metadata and cached reads.
pub(crate) const READ_COUNTERS: usize = 4;

pub(crate) type Rows = Box<dyn Iterator<Item = Result<(usize, Vec<Row>)>> + Send>;

pub(crate) enum Source {
    Owned(Rows),
    Borrowed(Box<FileRows>),
}

/// The counters a scan reports: what its reads cost, and the stored rows they returned.
#[derive(Clone)]
pub(crate) struct Counters {
    /// Bytes, payloads, metadata and cached reads.
    pub reads: [Count; READ_COUNTERS],
    /// Stored rows read.
    pub rows: Count,
    pub partition: usize,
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

pub(crate) struct FileRows {
    index: usize,
    workspace: shukuzo_core::memory::Charge,
    memory: MemoryReservation,
    cursor: cursor::Rows,
    counters: Option<Counters>,
    decoded: Option<Count>,
    removed: Option<Arc<str>>,
    counted: [u64; READ_COUNTERS],
    /// The most rows of one delivery.
    limit: NonZeroUsize,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl FileRows {
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    pub(crate) fn count_versions(&mut self, bound: NonZeroUsize) -> Result<Option<usize>> {
        if !(self.active)() {
            return Ok(None);
        }
        let retained = self.cursor.retained_output_bytes().map_err(external("history"))?;
        self.memory.try_resize(retained)?;
        let count = self.cursor.count_storage(
            &mut self.workspace,
            &|bytes| reserve(&self.memory, bytes),
            Some(self.active.as_ref()),
            bound,
        );
        self.count_reads()?;
        let count = count.map_err(external("history"))?;
        let remaining = self.cursor.retained_output_bytes().map_err(external("history"))?;
        self.memory.try_resize(remaining)?;
        if let Some(count) = count
            && let Some(counters) = &self.counters
        {
            counters.rows.add(count);
        }
        Ok(count)
    }

    pub(crate) fn visit<T>(
        &mut self,
        bound: NonZeroUsize,
        mut receive: impl for<'row> FnMut(
            &mut dyn Iterator<Item = core::result::Result<Version<'row>, StoreError>>,
        ) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        while (self.active)() {
            let retained = self.cursor.retained_output_bytes().map_err(external("history"))?;
            self.memory.try_resize(retained)?;
            let mut result = Ok(None);
            let continued = self.cursor.visit_storage(
                &mut self.workspace,
                &|bytes| reserve(&self.memory, bytes),
                Some(self.active.as_ref()),
                bound,
                &mut |rows, read| {
                    if let Some(counters) = &self.counters {
                        counters.rows.add(read);
                    }
                    let mut last = None;
                    let mut blocks = 0;
                    let mut rows = rows.map(|row| observe_block(row, &mut last, &mut blocks));
                    result = receive(&mut rows);
                    if let Some(decoded) = &self.decoded {
                        decoded.add(blocks);
                    }
                    if result.is_err() { Err(StoreError::QueryClosed) } else { Ok(()) }
                },
            );
            self.count_reads()?;
            let batch = result?;
            if !continued.map_err(external("history"))? || batch.is_some() {
                return Ok(batch);
            }
        }
        Ok(None)
    }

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
            let retained = self.cursor.retained_output_bytes().map_err(external("history"))?;
            self.memory.try_resize(retained)?;
            let rows = self.cursor.read_rows_with(
                &mut self.workspace,
                &|bytes| reserve(&self.memory, bytes),
                Some(self.active.as_ref()),
                self.limit,
            );
            self.count_reads()?;
            let Some(mut rows) = rows.map_err(external("history"))? else { return Ok(None) };
            if let Some(name) = &self.removed
                && let Some(row) = rows.iter().find(|row| row.payload() != [0])
            {
                return Err(DataFusionError::Execution(format!(
                    "block {} writes a value under the undeclared prefix of {name}",
                    row.block
                )));
            }
            if let Some(counters) = &self.counters {
                counters.rows.add(rows.len());
            }
            admit(&mut rows, &self.admitting, &self.memory.new_empty())?;
            if let Some(decoded) = &self.decoded {
                decoded.add(rows.chunk_by(|row, following| row.block == following.block).count());
            }
            if !rows.is_empty() {
                // The decoder splits its output and drains this delivery before the next read.
                return Ok(Some((self.index, rows)));
            }
        }
    }
}

fn observe_block<'row>(
    row: core::result::Result<Version<'row>, StoreError>,
    last: &mut Option<u32>,
    count: &mut usize,
) -> core::result::Result<Version<'row>, StoreError> {
    if let Ok(version) = &row
        && *last != Some(version.block)
    {
        *last = Some(version.block);
        *count += 1;
    }
    row
}

fn reserve(memory: &MemoryReservation, bytes: usize) -> core::result::Result<(), StoreError> {
    memory.try_resize(bytes).map_err(|error| StoreError::MemoryAdmission(Box::new(error)))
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
    first_write: Option<u32>,
    metrics: Option<ExecutionPlanMetricsSet>,
    counters: Option<Counters>,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

impl<I: Iterator<Item = (Result<Vec<Row>, StoreError>, Reads)>> PointRows<I> {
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
            if let Some(first) = self.first_write
                && rows.iter().any(|row| row.write_block().is_none_or(|at| at < first))
            {
                return Err(DataFusionError::Execution(format!(
                    "storage row has no held write; writes are held from block {first}"
                )));
            }
            if !rows.is_empty() {
                return Ok(Some((self.index, rows)));
            }
        }
    }
}

impl<I: Iterator<Item = (Result<Vec<Row>, StoreError>, Reads)>> Iterator for PointRows<I> {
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
) -> Result<Source> {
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
        Read::Point { history, sources, entry, block, prefix, exact, provenance, _inputs: _ } => {
            point_rows(
                index,
                history.as_ref(),
                sources.as_ref(),
                &PointKey {
                    entry,
                    block: *block,
                    prefix,
                    exact: *exact,
                    known_only: typed.is_some(),
                    provenance: *provenance,
                },
                reading,
            )
            .map(Source::Owned)
        }
    }
}

struct FileInput<'input> {
    index: usize,
    view: &'input Arc<History>,
    kind: &'input Storage,
    typed: &'input Option<Typed>,
}

struct PointKey<'key> {
    entry: &'key Entry,
    block: u32,
    prefix: &'key Vec<u8>,
    exact: bool,
    known_only: bool,
    provenance: shukuzo_store::availability::Provenance,
}

fn file_rows(
    file: &FileInput<'_>,
    input_blocks: &RangeInclusive<u32>,
    blocks: Option<RangeInclusive<u32>>,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    reading: Reading<'_>,
) -> Result<Source> {
    let FileInput { index, view, kind, typed } = *file;
    let Reading { context, scan, counters, batch_size, active } = reading;
    let blocks = match blocks {
        Some(requested) => {
            let Some(shared) = overlap(requested, input_blocks) else {
                return Ok(Source::Owned(Box::new(core::iter::empty())));
            };
            shared
        }
        None => input_blocks.clone(),
    };
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
    if let Some(typed) = typed
        && typed.aligned.is_none()
        && (typed.storage.is_some() || typed.extrinsics.is_some())
    {
        let _ = view.declaration(entry, &typed.metadata, &blocks).map_err(external("history"))?;
    }
    let memory = MemoryConsumer::new("history input").register(context.memory_pool());
    let mut cursor =
        view.scan(&Kind::Storage(kind.clone()), blocks).map_err(external("history"))?;
    let direction =
        scan.map(|scan| scan.reverse).unwrap_or(shukuzo_store::import::Direction::Forward);
    cursor.select_reverse(direction).map_err(external("history"))?;
    if let Some(typed) = typed {
        let mut prefix = crate::history::entry_prefix(entry);
        prefix.extend_from_slice(&typed.prefix);
        cursor.restrict_prefix(prefix).map_err(external("history"))?;
    }
    // reason: Scan::execute installs the scan and its counters together.
    let decoded = scan.zip(counters.as_ref()).map(|(scan, counters)| {
        MetricBuilder::new(&scan.metrics).counter("blocks_decoded", counters.partition)
    });
    // A fetch can end within any row, so each delivery then holds one.
    let limit = match scan.and_then(|scan| scan.fetch) {
        Some(_) => NonZeroUsize::MIN,
        None => batch_size,
    };
    let storage_input = matches!(entry, Entry::Main(_) | Entry::Child(_))
        && typed.as_ref().is_some_and(|typed| {
            typed.storage.is_some() && typed.runs.is_empty() && typed.removed.is_none()
        });
    let borrowed =
        storage_input && scan.is_none_or(|scan| scan.fetch.is_none()) && admitting.is_empty();
    let reader = Box::new(FileRows {
        index,
        workspace: crate::table::charge(Arc::new(memory.new_empty()))?,
        memory,
        cursor,
        counters,
        decoded,
        removed: typed.as_ref().and_then(|typed| typed.removed.clone()),
        counted: [0; READ_COUNTERS],
        limit,
        admitting,
        active,
    });
    Ok(if borrowed { Source::Borrowed(reader) } else { Source::Owned(reader) })
}

fn point_rows(
    index: usize,
    history: Option<&Arc<History>>,
    sources: Option<&Arc<shukuzo_store::availability::Sources>>,
    key: &PointKey<'_>,
    reading: Reading<'_>,
) -> Result<Rows> {
    let PointKey { entry, block, prefix, exact, provenance, known_only } = *key;
    let Reading { context, scan, counters, batch_size, active } = reading;
    let memory =
        Arc::new(MemoryConsumer::new("point native inputs").register(context.memory_pool()));
    let mut charge = crate::table::charge(memory)?;
    let first_write =
        if known_only && matches!(provenance, shukuzo_store::availability::Provenance::Reported) {
            match (sources, history) {
                (Some(sources), _) => Some(sources.first_write()),
                (None, Some(history)) => history.first_write(block),
                (None, None) => None,
            }
        } else {
            None
        };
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
        first_write,
        metrics: scan.map(|scan| scan.metrics.clone()),
        counters,
        active,
    }))
}
