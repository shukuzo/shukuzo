use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{BinaryArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::{BooleanBuffer, Buffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::file::{Row, Storage, Version};
use shukuzo_store::finality::Finalized;
use shukuzo_store::import::{Direction, History, cursor};
use shukuzo_store::{ReadView, StoreError, schema};

use crate::boundary::{self, Client, Failure};
use crate::history::{self, Capture, Input, Read, Scan, Typed};
use crate::session::control::StatementControl;
use crate::{error, lookup};

/// Number of read counters of a scan: bytes, payloads, metadata and cached reads.
pub(crate) const READ_COUNTERS: usize = 4;

pub(crate) enum Source {
    Owned(Box<PointRows>),
    File(Box<FileRows>),
    Indexed(Box<IndexedRows>),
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
    memory: MemoryReservation,
    cursor: Capture,
    delivery: Delivery,
    counted: [u64; READ_COUNTERS],
    last_block: Option<u32>,
}

/// What a file's deliveries are checked against and counted in.
struct Delivery {
    counters: Option<Counters>,
    control: Option<Arc<StatementControl>>,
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
        let (count, reads) = self
            .cursor
            .client
            .count_storage(self.cursor.id, history::row_limit(bound))
            .map_err(|error| error.into_error().context("history"))?;
        self.count_reads(reads)?;
        let Ok(count) = count.map(usize::try_from).transpose() else {
            return Err(exhausted("row count"));
        };
        if let Some(count) = count
            && let Some(counters) = &self.delivery.counters
        {
            counters.rows.add(count);
        }
        Ok(count)
    }

    /// Visits the next delivery that keeps a row, its versions checked and admitted, until
    /// `receive` answers or the input ends.
    pub(crate) fn visit<T, Receive: for<'row> FnMut(&[Version<'row>]) -> Result<Option<T>>>(
        &mut self,
        bound: NonZeroUsize,
        mut receive: Receive,
    ) -> Result<Option<T>> {
        // Bound: each pass consumes one cursor delivery until the cursor ends or receive answers.
        loop {
            let (rows, progress) = self
                .cursor
                .client
                .visit(self.cursor.id, history::row_limit(bound))
                .map_err(|error| error.into_error().context("history"))?;
            self.count_reads(progress.reads)?;
            if !progress.continued {
                return Ok(None);
            }
            let Ok(read) = usize::try_from(progress.read) else {
                return Err(exhausted("row count"));
            };
            let batch = self.delivery.deliver(
                &rows.0,
                read,
                &self.memory,
                &mut self.last_block,
                &mut receive,
            )?;
            if batch.is_some() {
                return Ok(batch);
            }
        }
    }

    fn count_reads(&mut self, reads: Reads) -> Result<()> {
        if self.delivery.counters.is_none() && self.delivery.control.is_none() {
            return Ok(());
        }
        let mut totals = [0; READ_COUNTERS];
        for cursor::FileReads { file: _, bytes, payloads, metadata, cached } in reads {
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
        if let Some(control) = &self.delivery.control {
            control.add_bytes_fetched(deltas[0]);
        }
        if let Some(counters) = &self.delivery.counters {
            add_reads(&counters.reads, &deltas)?;
        }
        Ok(())
    }
}

impl Delivery {
    /// Hands one delivery's versions, checked, counted and admitted, to `receive` unless none
    /// is left. `read` is the rows the cursor's passes read for it.
    fn deliver<'row, T, Receive: FnMut(&[Version<'row>]) -> Result<Option<T>>>(
        &self,
        rows: &'row [boundary::scan::Version<Vec<u8>>],
        read: usize,
        memory: &MemoryReservation,
        last_block: &mut Option<u32>,
        receive: &mut Receive,
    ) -> Result<Option<T>> {
        let (mut versions, _slots) = held(rows, memory)?;
        undeclared(&versions, self.removed.as_deref())?;
        if let Some(counters) = &self.counters {
            counters.rows.add(if self.countable { read } else { versions.len() });
        }
        history::admit(&mut versions, &self.admitting, &memory.new_empty())?;
        if let Some(decoded) = &self.decoded {
            let mut distinct_blocks: usize = 0;
            for row in &versions {
                if *last_block != Some(row.block) {
                    *last_block = Some(row.block);
                    distinct_blocks += 1;
                }
            }
            decoded.add(distinct_blocks);
        }
        if let Some(control) = &self.control {
            control.record_blocks(versions.iter().map(|row| row.block));
        }
        if versions.is_empty() { Ok(None) } else { receive(&versions) }
    }
}

fn held<'row>(
    rows: &'row [boundary::scan::Version<Vec<u8>>],
    memory: &MemoryReservation,
) -> Result<(Vec<Version<'row>>, MemoryReservation)> {
    let mut bytes = size_of_val(rows) + rows.len() * size_of::<Version<'_>>();
    for row in rows {
        bytes += row.key.capacity();
        if let Some((_, value)) = &row.value {
            bytes += value.capacity();
        }
    }
    let slots = memory.new_empty();
    slots.try_grow(bytes)?;
    let mut versions = Vec::with_capacity(rows.len());
    for row in rows {
        let value = row
            .value
            .as_ref()
            .map(|(hashed, value)| StorageBytes { hashed: *hashed, bytes: value.as_slice() });
        versions.push(Version { key: &row.key, block: row.block, value });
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

/// The extrinsics a run's postings name, in the order its scan reads blocks.
pub(crate) struct IndexedRows {
    index: usize,
    client: Arc<Client>,
    blocks: RangeInclusive<u32>,
    bodies: Option<Capture>,
    cursor: lookup::GroupedCursor<u32>,
    counters: Option<Counters>,
    control: Option<Arc<StatementControl>>,
}

impl IndexedRows {
    pub(crate) const fn index(&self) -> usize {
        self.index
    }

    /// How many of the next extrinsics, at least up to `bound`, are passed over unread; none once
    /// all are.
    pub(crate) fn count(&mut self, bound: NonZeroUsize) -> Result<Option<usize>> {
        let mut count: usize = 0;
        // Bound: consumes one block's postings per pass until `bound` is reached or the cursor ends.
        while count < bound.get() {
            let Some(group) = self.cursor.next_group(position)? else { break };
            count += group.rows.len();
        }
        if count == 0 {
            return Ok(None);
        }
        if let Some(counters) = &self.counters {
            counters.rows.add(count);
        }
        Ok(Some(count))
    }

    /// The raw bodies of the next extrinsics, bounded by `bound` rows and `BATCH_BYTES`, held in
    /// `charge`; none once all are read.
    pub(crate) fn bodies(
        &mut self,
        bound: NonZeroUsize,
        charge: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        let direction = self.cursor.direction();
        let mut batch = IndexedBatch {
            ordinals: Vec::new(),
            blocks: Vec::new(),
            offsets: Vec::new(),
            values: Vec::new(),
            charge,
        };
        let mut body_reads = 0;
        // Bound: consumes one block's postings per pass until the row or byte limit is reached.
        while let Some(lookup::Group { block, rows }) = self.cursor.next_group(position)? {
            let bodies = match &self.bodies {
                Some(bodies) => bodies,
                None => self.bodies.insert(Capture::history(
                    &self.client,
                    &Entry::Extrinsics,
                    self.blocks.clone(),
                    "indexed body",
                )?),
            };
            let (mut values, bytes) = self
                .client
                .bodies(bodies.id, vec![block])
                .map_err(|error| error.into_error().context("indexed body"))?;
            body_reads += bytes;
            let Some(Some(body)) = values.pop() else {
                return Err(error::external("indexed body")(StoreError::MissingHistory { block }));
            };
            read_indexed_group(&body, block, rows, direction, &mut batch)?;
            if batch.ordinals.len() >= bound.get()
                || batch.values.len() >= crate::table::BATCH_BYTES
            {
                break;
            }
        }
        if batch.ordinals.is_empty() {
            return Ok(None);
        }
        let rows = batch.ordinals.len();
        if let Some(counters) = &self.counters {
            counters.rows.add(rows);
        }
        if let Some(control) = &self.control {
            control.record_blocks(batch.blocks.iter().copied());
            control.add_bytes_fetched(body_reads);
        }
        batch.charge.grow(rows.div_ceil(8)).map_err(lookup::memory)?;
        let encoded = BinaryArray::new(
            OffsetBuffer::new(ScalarBuffer::from(batch.offsets)),
            Buffer::from_vec(batch.values),
            None,
        );
        let result = RecordBatch::try_new(
            schema::extrinsics(&Field::new("value", DataType::Binary, true)),
            vec![
                Arc::new(UInt32Array::from(batch.ordinals)),
                Arc::new(UInt32Array::from(batch.blocks)),
                Arc::new(BooleanArray::new(BooleanBuffer::new_unset(rows), None)),
                Arc::new(encoded),
            ],
        )?;
        Ok(Some(result))
    }
}

struct IndexedBatch<'charge> {
    ordinals: Vec<u32>,
    blocks: Vec<u32>,
    offsets: Vec<i32>,
    values: Vec<u8>,
    charge: &'charge mut Charge,
}

fn reserve_slots<T>(charge: &mut Charge, items: &mut Vec<T>, needed: usize) -> Result<()> {
    let additional =
        if items.len() + needed > items.capacity() { needed.max(items.capacity()) } else { 0 };
    charge.reserve(items, additional).map_err(lookup::memory)
}

fn ordered_group(group: &[(u32, u32)], direction: Direction) -> impl Iterator<Item = &(u32, u32)> {
    match direction {
        Direction::Forward => either::Either::Left(group.iter()),
        Direction::Reverse => either::Either::Right(group.iter().rev()),
    }
}

fn read_indexed_group(
    body: &[Vec<u8>],
    block: u32,
    group: &[(u32, u32)],
    direction: Direction,
    batch: &mut IndexedBatch<'_>,
) -> Result<()> {
    let mut scratch = batch.charge.split(0);
    let mut held = size_of_val(body);
    for value in body {
        held += value.capacity();
    }
    scratch.grow(held).map_err(StoreError::from).map_err(error::external("indexed body"))?;
    let mut group_bytes: usize = 0;
    for &(_, ordinal) in ordered_group(group, direction) {
        let found = usize::try_from(ordinal).ok().and_then(|at| body.get(at));
        let Some(encoded) = found else {
            return Err(DataFusionError::Execution(format!(
                "indexed extrinsic {ordinal} has no source at block {block}"
            )));
        };
        group_bytes += encoded.len();
    }
    let wanted = batch.values.len() + group_bytes;
    let target = if wanted > batch.values.capacity() {
        wanted.max((batch.values.capacity() * 2).min(crate::table::BATCH_BYTES))
    } else {
        wanted
    };
    let additional = target - batch.values.len();
    batch.charge.reserve(&mut batch.values, additional).map_err(lookup::memory)?;
    let count = group.len();
    let initial = usize::from(batch.offsets.is_empty());
    reserve_slots(batch.charge, &mut batch.offsets, count + initial)?;
    reserve_slots(batch.charge, &mut batch.ordinals, count)?;
    reserve_slots(batch.charge, &mut batch.blocks, count)?;
    if initial == 1 {
        batch.offsets.push(0_i32);
    }
    for &(_, ordinal) in ordered_group(group, direction) {
        let at = usize::try_from(ordinal).expect("every ordinal was validated above");
        let encoded = body.get(at).expect("every extrinsic was validated above");
        batch.ordinals.push(ordinal);
        batch.blocks.push(block);
        batch.values.extend_from_slice(encoded);
        let Ok(end) = i32::try_from(batch.values.len()) else {
            return Err(exhausted("indexed body"));
        };
        batch.offsets.push(end);
    }
    Ok(())
}

/// The block and position of the extrinsic the posting `row` names under `prefix`.
fn position(row: &Row, prefix: &[u8]) -> Result<(u32, u32)> {
    let (entry, mut suffix) = lookup::source(row, prefix)?;
    let ordinal =
        Compact::<u32>::decode(&mut suffix).map_err(error::external("extrinsic posting"))?.0;
    if entry != Entry::Extrinsics || !suffix.is_empty() {
        return Err(error::external("extrinsic posting")(StoreError::UnexpectedKey));
    }
    Ok((row.block, ordinal))
}

fn require_writes(rows: &[Row], first: u32) -> Result<()> {
    // The imported state writes every value at its own block.
    if rows
        .iter()
        .any(|row| row.block < first || (row.block != first && row.write_block().is_none()))
    {
        return Err(DataFusionError::Execution(format!(
            "storage row has no held write; writes are held from block {first}"
        )));
    }
    Ok(())
}

enum PointSource {
    Exact(Option<(Vec<Row>, Reads)>),
    Prefix(Capture),
}

pub(crate) struct PointRows {
    index: usize,
    charge: Charge,
    rows: PointSource,
    blocks: Option<RangeInclusive<u32>>,
    first_write: Option<u32>,
    metrics: Option<ExecutionPlanMetricsSet>,
    counters: Option<Counters>,
    control: Option<Arc<StatementControl>>,
}

impl PointRows {
    pub(crate) fn advance(&mut self) -> Result<Option<(usize, Vec<Row>)>> {
        // Bound: each pass consumes one point-row batch from the finite iterator until it ends.
        loop {
            let next = match &mut self.rows {
                PointSource::Exact(item) => item.take(),
                PointSource::Prefix(cursor) => cursor
                    .client
                    .next_point(cursor.id)
                    .map_err(|error| error.into_error().context("point"))?,
            };
            let Some((mut rows, reads)) = next else { return Ok(None) };
            let mut bytes = rows.capacity() * size_of::<Row>();
            for row in &rows {
                bytes += row.capacity();
            }
            self.charge
                .resize(bytes)
                .map_err(StoreError::from)
                .map_err(error::external("point"))?;
            self.count_reads(reads)?;
            if let Some(counters) = &self.counters {
                counters.rows.add(rows.len());
            }
            // Authenticated winners keep tombstones until all older versions lose.
            rows.retain(|row| row.payload() != [0]);
            if let Some(control) = &self.control
                && !rows.is_empty()
            {
                control.record_blocks(rows.iter().map(|row| row.block));
            }
            if let Some(first) = self.first_write {
                require_writes(&rows, first)?;
            }
            if let Some(blocks) = &self.blocks {
                rows.retain(|row| blocks.contains(&row.block));
            }
            if !rows.is_empty() {
                return Ok(Some((self.index, rows)));
            }
        }
    }

    fn count_reads(&self, reads: Reads) -> Result<()> {
        for cursor::FileReads { file, bytes, payloads, metadata, cached } in reads {
            if let Some(control) = &self.control {
                control.add_bytes_fetched(bytes);
            }
            if let Some(metrics) = &self.metrics {
                MetricBuilder::new(metrics).counter(format!("file=[[{}]]", file.name()), 0).add(1);
            }
            if let Some(counters) = &self.counters {
                add_reads(&counters.reads, &[bytes, payloads, metadata, cached])?;
            }
        }
        Ok(())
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
}

/// The native rows of `input`, the `index`th input of its source.
pub(crate) fn rows(
    index: usize,
    input: &Input,
    remaining: &mut Option<RangeInclusive<u32>>,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    reading: Reading<'_>,
) -> Result<Option<Source>> {
    let typed = input.typed.as_deref();
    let direction = reading.scan.map(|scan| scan.reverse).unwrap_or(Direction::Forward);
    match &input.read {
        Read::Missing { blocks } => Err(error::external("changes")(StoreError::MissingHistory {
            block: history::first(blocks, direction),
        })),
        #[cfg(test)]
        Read::Range { source: history::Source::Captured(view), kind, blocks } => {
            file_rows(&FileInput { index, view, kind, typed }, blocks, admitting, reading).map(Some)
        }
        Read::Range { source: history::Source::Pinned(client), kind, blocks } => {
            let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
            let range = remaining.take();
            let range = range.as_ref().unwrap_or(blocks);
            crate::probe::reach(crate::probe::Site::BeforeHistory {
                config: reading.context.session_config(),
            });
            let relation =
                if matches!(entry, Entry::Extrinsics) { "extrinsics" } else { "history" };
            let (captured, span) = Capture::entered(client, entry, range, direction, relation)?;
            *remaining = history::after(range, &span, direction);
            if !has_writes(client, typed, &span)? {
                client
                    .require(captured.id, BTreeSet::from([entry.clone()]), span)
                    .map_err(|error| error.into_error().context("history"))?;
                return Ok(None);
            }
            file_rows(&FileInput { index, view: &captured, kind, typed }, &span, admitting, reading)
                .map(Some)
        }
        Read::Indexed { postings: _, blocks: _ } => unreachable!("postings open with their run"),
        Read::Point { client, entry, block, blocks, prefix, exact, provenance, inputs: _ } => {
            point_rows(
                index,
                client,
                &PointKey {
                    entry,
                    block: *block,
                    blocks,
                    prefix,
                    exact: *exact,
                    known_only: typed.is_some(),
                    provenance: *provenance,
                },
                reading,
            )
            .map(|rows| Some(Source::Owned(rows)))
        }
    }
}

fn has_writes(client: &Client, typed: Option<&Typed>, span: &RangeInclusive<u32>) -> Result<bool> {
    let Some(typed) = typed else { return Ok(true) };
    let history::Declared::Storage(declared) = &typed.declared else { return Ok(true) };
    if typed.keys.len() < declared.hasher_count() {
        return Ok(true);
    }
    let key = history::slot(&declared.entry, &typed.prefix);
    let ranges = client
        .key_write_ranges(declared.entry.clone(), key, span.clone())
        .map_err(|error| error.into_error().context("history"))?;
    Ok(!ranges.is_empty())
}

struct FileInput<'input> {
    index: usize,
    view: &'input Capture,
    kind: &'input Storage,
    typed: Option<&'input Typed>,
}

struct PointKey<'key> {
    entry: &'key Entry,
    block: u32,
    blocks: &'key RangeInclusive<u32>,
    prefix: &'key Vec<u8>,
    exact: bool,
    known_only: bool,
    provenance: shukuzo_store::availability::Provenance,
}

fn file_rows(
    file: &FileInput<'_>,
    blocks: &RangeInclusive<u32>,
    admitting: Vec<Arc<dyn PhysicalExpr>>,
    reading: Reading<'_>,
) -> Result<Source> {
    let FileInput { index, view, kind, typed } = *file;
    let Reading { context, scan, counters, batch_size: _ } = reading;
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
    let memory = MemoryConsumer::new("history input").register(context.memory_pool());
    memory.try_grow(size_of::<FileRows>())?;
    let relation = if matches!(entry, Entry::Extrinsics) { "extrinsics" } else { "history" };
    let direction = scan.map(|scan| scan.reverse).unwrap_or(Direction::Forward);
    let prefix = typed.map(|typed| history::slot(entry, &typed.prefix));
    let cursor = view.scan(kind.clone(), blocks.clone(), direction, prefix, relation)?;
    // reason: the call to `Scan::execute` installs the scan and its counters together.
    let decoded = match (scan, counters.as_ref()) {
        (Some(scan), Some(counters)) => {
            Some(MetricBuilder::new(&scan.metrics).counter("blocks_decoded", counters.partition))
        }
        (None, _) | (Some(_), None) => None,
    };
    let storage_input = matches!(entry, Entry::Main(_) | Entry::Child(_))
        && typed.is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Storage(_)) && typed.removed.is_none()
        });
    let countable =
        storage_input && scan.is_none_or(|scan| scan.fetch.is_none()) && admitting.is_empty();
    let control = context.session_config().get_extension::<StatementControl>();
    let reader = Box::new(FileRows {
        index,
        memory,
        cursor,
        delivery: Delivery {
            counters,
            control,
            decoded,
            removed: typed.and_then(|typed| typed.removed.clone()),
            admitting,
            countable,
        },
        counted: [0; READ_COUNTERS],
        last_block: None,
    });
    Ok(Source::File(reader))
}

/// The extrinsics `postings` name within `blocks`, read in the scan's order.
pub(crate) fn indexed_rows(
    index: usize,
    postings: &mut lookup::Prepared,
    blocks: &RangeInclusive<u32>,
    member: Option<&[u8]>,
    reading: Reading<'_>,
) -> Result<Source> {
    let Reading { context, scan: _, counters, batch_size: _ } = reading;
    let control = context.session_config().get_extension::<StatementControl>();
    let cursor =
        postings.enter(blocks.clone(), Some(Entry::Extrinsics), member, control.clone())?;
    let (client, covered) = cursor.source();
    Ok(Source::Indexed(Box::new(IndexedRows {
        index,
        client,
        blocks: covered,
        bodies: None,
        cursor: cursor.grouped(),
        counters,
        control,
    })))
}

fn point_rows(
    index: usize,
    client: &Arc<Client>,
    key: &PointKey<'_>,
    reading: Reading<'_>,
) -> Result<Box<PointRows>> {
    let PointKey { entry, block, blocks, prefix, exact, provenance, known_only: _ } = *key;
    let Reading { context, scan, counters, batch_size } = reading;
    let control = context.session_config().get_extension::<StatementControl>();
    let memory =
        Arc::new(MemoryConsumer::new("point native inputs").register(context.memory_pool()));
    let charge = crate::table::charge(memory)?;
    let first_write = if key.known_only
        && matches!(provenance, shukuzo_store::availability::Provenance::Reported)
    {
        Some(client.open().starting_state.clone().map_err(Failure::into_error)?)
    } else {
        None
    };
    let rows = if exact {
        let (mut found, reads) = client
            .point_pairs(entry.clone(), vec![(Some(prefix.clone()), block)], provenance)
            .map_err(|error| error.into_error().context("point"))?;
        let row = found.pop().expect("one answer for the requested key");
        PointSource::Exact(Some((Vec::from_iter(row), reads)))
    } else {
        let id = client
            .as_of_rows(
                entry.clone(),
                block,
                prefix.clone(),
                history::row_limit(batch_size),
                provenance,
            )
            .map_err(|error| error.into_error().context("point"))?;
        PointSource::Prefix(Capture { client: Arc::clone(client), id })
    };
    let filter_blocks = if matches!(provenance, shukuzo_store::availability::Provenance::Reported) {
        Some(blocks.clone())
    } else {
        None
    };
    Ok(Box::new(PointRows {
        index,
        charge,
        rows,
        blocks: filter_blocks,
        first_write,
        metrics: scan.map(|scan| scan.metrics.clone()),
        counters,
        control,
    }))
}

/// Streams stored writes and removals of one key across D1 sub-spans in `Forward` or `Reverse`
/// order, counting bytes and distinct blocks once into `StatementControl`.
pub(crate) struct KeyWrites {
    client: Arc<Client>,
    entry: Entry,
    key: Vec<u8>,
    direction: Direction,
    spans: Vec<RangeInclusive<u32>>,
    cursor: Option<Capture>,
    control: Option<Arc<StatementControl>>,
    counted_bytes: u64,
}

/// Target key, entry, block range and direction for a `KeyWrites` scan.
pub(crate) struct KeyWriteSpec<'spec> {
    pub entry: Entry,
    pub key: &'spec [u8],
    pub blocks: &'spec RangeInclusive<u32>,
    pub direction: Direction,
}

/// Opens a bounded D1 write stream for `spec.key` under `spec.entry` across `spec.blocks`.
pub(crate) fn key_writes(
    view: &ReadView,
    head: &Finalized,
    _captured: Arc<History>,
    spec: KeyWriteSpec<'_>,
    _pool: &Arc<dyn datafusion::execution::memory_pool::MemoryPool>,
    control: Option<Arc<StatementControl>>,
) -> Result<KeyWrites> {
    let client = boundary::loopback(view.clone(), head, None)?;
    let mut spans = if spec.blocks.is_empty() {
        Vec::new()
    } else {
        client
            .key_write_ranges(spec.entry.clone(), Vec::from(spec.key), spec.blocks.clone())
            .map_err(|error| error.into_error().context("events"))?
    };
    if spec.direction == Direction::Forward {
        spans.reverse();
    }
    Ok(KeyWrites {
        client,
        entry: spec.entry,
        key: Vec::from(spec.key),
        direction: spec.direction,
        spans,
        cursor: None,
        control,
        counted_bytes: 0,
    })
}

/// One stored write of a key: its block and optional raw bytes (`None` for a deletion).
pub(crate) struct KeyWrite {
    pub block: u32,
    pub bytes: Option<Vec<u8>>,
}

impl KeyWrites {
    /// Returns the next bounded delivery of writes of this key, or `None` when every D1 sub-span
    /// has ended.
    pub(crate) fn next_batch(
        &mut self,
        bound: NonZeroUsize,
        admit: &mut Charge,
    ) -> Result<Option<Vec<KeyWrite>>> {
        // Bound: each pass advances the open cursor or pops one finite D1 span until output or EOF.
        loop {
            if self.cursor.is_none() {
                let Some(span) = self.spans.pop() else { return Ok(None) };
                let captured = Capture::history(&self.client, &self.entry, span.clone(), "events")?;
                let cursor = captured.scan(
                    Storage::Changes(self.entry.clone()),
                    span,
                    self.direction,
                    Some(self.key.clone()),
                    "events",
                )?;
                self.counted_bytes = 0;
                self.cursor = Some(cursor);
            }
            let Some(cursor) = self.cursor.as_mut() else { return Ok(None) };
            let (rows, progress) = cursor
                .client
                .visit(cursor.id, history::row_limit(bound))
                .map_err(|error| error.into_error().context("events"))?;
            self.count_bytes(progress.reads);
            let mut batch = Vec::new();
            for row in rows.0 {
                if row.key != self.key {
                    continue;
                }
                let bytes = row.value.map(|(_, bytes)| bytes);
                let mut held = size_of::<KeyWrite>();
                if let Some(value) = &bytes {
                    held += value.capacity();
                }
                admit.grow(held).map_err(StoreError::from).map_err(error::external("events"))?;
                batch.push(KeyWrite { block: row.block, bytes });
            }
            if let Some(control) = &self.control {
                control.record_blocks(batch.iter().map(|write| write.block));
            }
            if !progress.continued {
                self.cursor = None;
            }
            if !batch.is_empty() {
                return Ok(Some(batch));
            }
        }
    }

    fn count_bytes(&mut self, reads: Reads) {
        let Some(control) = &self.control else { return };
        let mut total: u64 = 0;
        for cursor::FileReads { file: _, bytes, payloads: _, metadata: _, cached: _ } in reads {
            total = total.saturating_add(bytes);
        }
        let delta = total.saturating_sub(self.counted_bytes);
        self.counted_bytes = total;
        control.add_bytes_fetched(delta);
    }
}

#[cfg(test)]
mod tests {
    use shukuzo_store::file::raw::StorageRow as _;

    use super::*;

    #[test]
    fn only_the_imported_snapshot_carries_its_own_write_block() {
        let snapshot = |at| Row::try_new(b"key", at, b"value", 64).unwrap().seed();
        require_writes(&[snapshot(4092)], 4092).unwrap();
        let error = require_writes(&[snapshot(4093)], 4092).unwrap_err();
        assert!(format!("{error}").contains("writes are held from block 4092"), "{error}");
    }

    #[test]
    fn writes_before_the_imported_state_are_refused() {
        let early = Row::try_new(b"key", 4091, b"value", 64).unwrap();
        let error = require_writes(&[early], 4092).unwrap_err();
        assert!(format!("{error}").contains("writes are held from block 4092"), "{error}");
    }
}
