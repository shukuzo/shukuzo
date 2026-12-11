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
    File(Box<FileRows>),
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
    delivery: Delivery,
    counted: [u64; READ_COUNTERS],
    active: Arc<dyn Fn() -> bool + Send + Sync>,
}

/// What a file's deliveries are checked against and counted in.
struct Delivery {
    counters: Option<Counters>,
    decoded: Option<Count>,
    removed: Option<Arc<str>>,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    /// Whether the cursor's own count answers a count of the input's rows. Such a scan reports
    /// the rows its passes read; any other reports the rows delivered.
    countable: bool,
}

impl FileRows {
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    pub(crate) fn countable(&self) -> bool {
        self.delivery.countable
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
            && let Some(counters) = &self.delivery.counters
        {
            counters.rows.add(count);
        }
        Ok(count)
    }

    /// Visits the next delivery that keeps a row, its versions checked and admitted, until
    /// `receive` answers or the input ends.
    pub(crate) fn visit<T>(
        &mut self,
        bound: NonZeroUsize,
        mut receive: impl for<'row> FnMut(&[Version<'row>]) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        while (self.active)() {
            let retained = self.cursor.retained_output_bytes().map_err(external("history"))?;
            self.memory.try_resize(retained)?;
            let mut result = Ok(None);
            let (memory, delivery) = (&self.memory, &self.delivery);
            let continued = self.cursor.visit(
                &mut self.workspace,
                &|bytes| reserve(memory, bytes),
                Some(self.active.as_ref()),
                bound,
                &mut |rows, read| {
                    result = delivery.deliver(rows, read, memory, &mut receive);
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
        let Some(counters) = &self.delivery.counters else { return Ok(()) };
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
}

impl Delivery {
    /// Hands one delivery's versions, checked, counted and admitted, to `receive` unless none
    /// is left. `read` is the rows the cursor's passes read for it.
    fn deliver<'row, T>(
        &self,
        rows: &mut dyn Iterator<Item = core::result::Result<Version<'row>, StoreError>>,
        read: usize,
        memory: &MemoryReservation,
        receive: &mut impl FnMut(&[Version<'row>]) -> Result<Option<T>>,
    ) -> Result<Option<T>> {
        let (mut versions, _slots) = held(rows, memory)?;
        undeclared(&versions, self.removed.as_deref())?;
        if let Some(counters) = &self.counters {
            counters.rows.add(if self.countable { read } else { versions.len() });
        }
        admit(&mut versions, &self.admitting, &memory.new_empty())?;
        if let Some(decoded) = &self.decoded {
            decoded.add(versions.chunk_by(|row, next| row.block == next.block).count());
        }
        if versions.is_empty() { Ok(None) } else { receive(&versions) }
    }
}

/// One delivery's versions, checked, in a list whose slots the returned reservation holds.
fn held<'row>(
    rows: &mut dyn Iterator<Item = core::result::Result<Version<'row>, StoreError>>,
    memory: &MemoryReservation,
) -> Result<(Vec<Version<'row>>, MemoryReservation)> {
    // Every source provides a finite upper bound for one synchronous delivery.
    let (_, cap) = rows.size_hint();
    let Some(cap) = cap else { return Err(exhausted("unbounded storage delivery")) };
    let slots = memory.new_empty();
    slots.try_grow(cap * size_of::<Version<'_>>())?;
    let mut versions = Vec::with_capacity(cap);
    for row in rows {
        versions.push(row.map_err(external("history"))?);
    }
    Ok((versions, slots))
}

/// Refuses a value written under a prefix that `removed`, the name last declaring it, left only
/// for clean-up deletes.
fn undeclared(versions: &[Version<'_>], removed: Option<&str>) -> Result<()> {
    if let Some(name) = removed
        && let Some(version) = versions.iter().find(|version| version.value.is_some())
    {
        return Err(DataFusionError::Execution(format!(
            "block {} writes a value under the undeclared prefix of {name}",
            version.block
        )));
    }
    Ok(())
}

fn reserve(memory: &MemoryReservation, bytes: usize) -> core::result::Result<(), StoreError> {
    memory.try_resize(bytes).map_err(|error| StoreError::MemoryAdmission(Box::new(error)))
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
    let Reading { context, scan, counters, batch_size: _, active } = reading;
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
        && (typed.declared.storage.is_some() || typed.declared.extrinsics.is_some())
    {
        let _ = view
            .declaration(entry, &typed.declared.metadata, &blocks)
            .map_err(external("history"))?;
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
    let storage_input = matches!(entry, Entry::Main(_) | Entry::Child(_))
        && typed.as_ref().is_some_and(|typed| {
            typed.declared.storage.is_some() && typed.runs.is_empty() && typed.removed.is_none()
        });
    let countable =
        storage_input && scan.is_none_or(|scan| scan.fetch.is_none()) && admitting.is_empty();
    let reader = Box::new(FileRows {
        index,
        workspace: crate::table::charge(Arc::new(memory.new_empty()))?,
        memory,
        cursor,
        delivery: Delivery {
            counters,
            decoded,
            removed: typed.as_ref().and_then(|typed| typed.removed.clone()),
            admitting,
            countable,
        },
        counted: [0; READ_COUNTERS],
        active,
    });
    Ok(Source::File(reader))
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
