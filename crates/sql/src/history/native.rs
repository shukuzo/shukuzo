use core::iter::Peekable;
use core::mem;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::VecDeque;
use std::sync::Arc;
use std::vec;

use arrow::array::{
    ArrayRef, AsArray as _, BinaryArray, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::buffer::{BooleanBuffer, Buffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field, SchemaRef};
use bytes::Bytes;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::metrics::Count;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_store::availability::Provenance;
use shukuzo_store::file::{Storage, Version};
use shukuzo_store::import::{Columns, Direction, Page, Unread, cursor};
use shukuzo_store::{StoreError, schema};

use crate::block::set::BlockSet;
use crate::boundary::scan::{self, Versions};
use crate::boundary::{self, Client, Failure, Handle, Sought, Wanted};
use crate::error::{self, Place as _};
use crate::history::keys::Target;
use crate::history::{self, Input, Read, Scan, batches};
use crate::lookup;
use crate::predicate::Predicate;
use crate::session::control::StatementControl;

/// Number of read counters of a scan: bytes, payloads, metadata and cached reads.
const READ_COUNTERS: usize = 4;

pub(crate) enum Source {
    Owned(Box<PointRows>),
    File(Box<FileRows>),
    Indexed(Box<IndexedRows>),
    /// The rows of an entry the store keeps the count of.
    Counted(usize),
}

/// The counters a scan reports: what its reads cost, and the stored rows they returned.
#[derive(Clone)]
pub(crate) struct Counters {
    /// Bytes, payloads, metadata and cached reads.
    pub reads: [Count; READ_COUNTERS],
    /// Stored rows read.
    pub rows: Count,
    pub decoded: Count,
}

pub(crate) type Reads = Vec<cursor::FileReads>;

fn exhausted(message: &str) -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from(message))
}

impl Counters {
    fn count(&self, reads: Reads, control: Option<&StatementControl>) -> Result<()> {
        for cursor::FileReads { file: _, bytes, payloads, metadata, cached } in reads {
            if let Some(control) = control {
                control.add_bytes_fetched(bytes);
            }
            // reason: the counters and the totals hold four values each.
            for (counter, total) in self.reads.iter().zip([bytes, payloads, metadata, cached]) {
                let Ok(total) = usize::try_from(total) else {
                    return Err(exhausted("read counter"));
                };
                counter.add(total);
            }
        }
        Ok(())
    }
}

/// The deliveries of one scan, of which the answer that opened it brought the first.
#[clippy::has_significant_drop]
struct Deliveries {
    client: Arc<Client>,
    first: Option<scan::Delivery>,
    /// The node's scan while it has blocks left to read.
    rest: Option<Handle>,
}

impl Deliveries {
    /// Opens the scan `storage`, `sought` and `wanted` describe over the part of `remaining` that
    /// holds the first of them in reading order, which it takes out of them.
    fn open(
        client: &Arc<Client>,
        storage: Storage,
        remaining: &mut BlockSet,
        direction: Direction,
        sought: Sought,
        wanted: Wanted,
        rows: NonZeroUsize,
    ) -> Result<Self, Failure> {
        let rows = history::row_limit(rows);
        let (covered, first) =
            client.scan(storage, remaining.clone(), direction, sought, wanted, rows)?;
        let _ = remaining.take(usize::MAX, &covered, direction);
        let rest = first.rest;
        Ok(Self { client: Arc::clone(client), first: Some(first), rest })
    }

    /// The next delivery, of at most `rows` rows unless it is the first; none past the last.
    fn next(&mut self, rows: NonZeroUsize) -> Result<Option<scan::Delivery>, Failure> {
        if let Some(first) = self.first.take() {
            return Ok(Some(first));
        }
        let Some(id) = self.rest else { return Ok(None) };
        let next = self.client.visit(id, history::row_limit(rows))?;
        self.rest = next.rest;
        Ok(Some(next))
    }
}

impl Drop for Deliveries {
    fn drop(&mut self) {
        if let Some(id) = self.rest {
            let (Ok(()) | Err(_)) = self.client.release(id);
        }
    }
}

pub(crate) struct FileRows {
    index: usize,
    deliveries: Deliveries,
    wanted: Wanted,
    delivery: Delivery,
    last_block: Option<u32>,
}

/// What a file's deliveries are checked against and counted in.
struct Delivery {
    counters: Counters,
    control: Option<Arc<StatementControl>>,
    removed: Option<Arc<str>>,
    /// Whether the cursor's own count answers a count of the input's rows. Such a scan reports
    /// the rows its passes read; any other reports the rows delivered.
    countable: bool,
}

impl FileRows {
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    pub(crate) const fn counts(&self) -> bool {
        matches!(self.wanted, Wanted::Count)
    }

    /// How many the next rows are; none past the last.
    pub(crate) fn count(&mut self, bound: NonZeroUsize) -> Result<Option<usize>> {
        let Some((_, read)) = self.next(bound)? else { return Ok(None) };
        self.delivery.counters.rows.add(read);
        Ok(Some(read))
    }

    /// Visits the next delivery that keeps a row, its versions checked and admitted, until
    /// `receive` answers or the input ends.
    pub(crate) fn visit<T, Receive: for<'row> FnMut(&[Version<'row>]) -> Result<Option<T>>>(
        &mut self,
        bound: NonZeroUsize,
        mut receive: Receive,
    ) -> Result<Option<T>> {
        // Bound: each pass consumes one delivery until the scan ends or receive answers.
        while let Some((rows, read)) = self.next(bound)? {
            let batch = self.delivery.deliver(&rows, read, &mut self.last_block, &mut receive)?;
            if batch.is_some() {
                return Ok(batch);
            }
        }
        Ok(None)
    }

    /// The next delivery's versions and the rows read for it.
    fn next(&mut self, bound: NonZeroUsize) -> Result<Option<(Versions, usize)>> {
        let next = self.deliveries.next(bound);
        let Some(scan::Delivery { versions, read, reads, rest: _ }) =
            next.map_err(|error| error.into_error().at("history"))?
        else {
            return Ok(None);
        };
        self.count_reads(reads)?;
        let Ok(read) = usize::try_from(read) else { return Err(exhausted("row count")) };
        Ok(Some((versions, read)))
    }

    fn count_reads(&self, reads: Reads) -> Result<()> {
        self.delivery.counters.count(reads, self.delivery.control.as_deref())
    }
}

impl Delivery {
    /// Hands one delivery's versions, checked, counted and admitted, to `receive` unless none
    /// is left. `read` is the rows the cursor's passes read for it.
    fn deliver<'row, T, Receive: FnMut(&[Version<'row>]) -> Result<Option<T>>>(
        &self,
        rows: &'row Versions,
        read: usize,
        last_block: &mut Option<u32>,
        receive: &mut Receive,
    ) -> Result<Option<T>> {
        let versions: Vec<_> = rows.iter().collect();
        undeclared(&versions, self.removed.as_deref())?;
        self.counters.rows.add(if self.countable { read } else { versions.len() });

        let mut distinct_blocks: usize = 0;
        for row in &versions {
            if *last_block != Some(row.block) {
                *last_block = Some(row.block);
                distinct_blocks += 1;
            }
        }
        self.counters.decoded.add(distinct_blocks);
        if let Some(control) = &self.control {
            control.record_blocks(versions.iter().map(|row| row.block));
        }
        if versions.is_empty() { Ok(None) } else { receive(&versions) }
    }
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

/// The cursor of a run holds the postings of its blocks alone.
const EVERY_BLOCK: RangeInclusive<u32> = 0..=u32::MAX;

/// The extrinsics a run's postings name, in the order its scan reads blocks.
pub(crate) struct IndexedRows {
    index: usize,
    client: Arc<Client>,
    cursor: lookup::GroupedCursor,
    /// The blocks and positions named and not yet read.
    posted: VecDeque<(u32, u32)>,
    counters: Counters,
    control: Option<Arc<StatementControl>>,
}

impl IndexedRows {
    pub(crate) const fn index(&self) -> usize {
        self.index
    }

    /// How many of the next extrinsics are passed over unread; none once all are.
    pub(crate) fn count(&self) -> Result<Option<usize>> {
        let count = usize::try_from(self.cursor.count()?)
            .expect("a page of postings fits the address space");
        if count == 0 {
            return Ok(None);
        }
        self.counters.rows.add(count);
        Ok(Some(count))
    }

    /// Builds a batch directly from `(block, extrinsic)` postings without reading block bodies,
    /// evaluating any posting-only `predicate` directly on the postings.
    pub(crate) fn postings(
        &mut self,
        bound: NonZeroUsize,
        schema: &SchemaRef,
        predicate: Option<&Predicate>,
    ) -> Result<Option<RecordBatch>> {
        let direction = self.cursor.direction();
        // Bound: each pass consumes a finite page of postings until rows pass `predicate` or end.
        loop {
            if self.posted.is_empty() {
                let page = self.cursor.page(&EVERY_BLOCK)?;
                let positions = lookup::ordered(&page, direction);
                self.posted.extend(positions.map(|posting| (posting.block, posting.index)));
            }
            let rows = bound.get().min(self.posted.len());
            if rows == 0 {
                return Ok(None);
            }
            let mut blocks = Vec::with_capacity(rows);
            let mut ordinals = Vec::with_capacity(rows);
            for _ in 0..rows {
                let (block, ordinal) =
                    self.posted.pop_front().expect("rows bounded by posted.len()");
                blocks.push(block);
                ordinals.push(ordinal);
            }
            self.counters.rows.add(rows);
            let needs_time = has_column(schema, "timestamp")
                || predicate.is_some_and(|predicate| has_column(&predicate.schema, "timestamp"));
            let times = if needs_time {
                Some(crate::block::time::gather(
                    &self.client,
                    blocks.len(),
                    blocks.iter().copied().map(Some),
                )?)
            } else {
                None
            };
            let block_col: ArrayRef = Arc::new(UInt32Array::from(blocks));
            let ordinal_col: ArrayRef = Arc::new(UInt32Array::from(ordinals));
            let output = posting_batch(schema, rows, &block_col, &ordinal_col, times.as_ref())?;
            let Some(predicate) = predicate else { return Ok(Some(output)) };
            let input =
                posting_batch(&predicate.schema, rows, &block_col, &ordinal_col, times.as_ref())?;
            let mask = predicate.expression.evaluate(&input)?.into_array(rows)?;
            let mask = mask.as_boolean();
            let kept = mask.true_count();
            if kept == 0 {
                continue;
            }
            if schema.fields().is_empty() {
                return Ok(Some(RecordBatch::try_new_with_options(
                    Arc::clone(schema),
                    Vec::new(),
                    &RecordBatchOptions::new().with_row_count(Some(kept)),
                )?));
            }
            return Ok(Some(arrow::compute::filter_record_batch(&output, mask)?));
        }
    }

    /// The raw bodies of the next extrinsics, bounded by `BATCH_BYTES` and by `bound` rows or those
    /// of one block; none once all are read.
    pub(crate) fn bodies(&mut self, bound: NonZeroUsize) -> Result<Option<RecordBatch>> {
        let direction = self.cursor.direction();
        if self.posted.is_empty() {
            let page = self.cursor.page(&EVERY_BLOCK)?;
            let positions = lookup::ordered(&page, direction);
            self.posted.extend(positions.map(|posting| (posting.block, posting.index)));
        }
        let Some(&(first, _)) = self.posted.front() else { return Ok(None) };
        let together = self.posted.iter().take_while(|(block, _)| *block == first).count();
        let (lengths, values, read) = self
            .client
            .extrinsics(self.posted.iter().copied().take(bound.get().max(together)).collect())
            .map_err(|error| error.into_error().at("indexed body"))?;
        let rows = lengths.len();
        let sizes = lengths.iter().flatten();
        let offsets = OffsetBuffer::from_lengths(
            sizes.map(|size| usize::try_from(*size).expect("a reply fits memory")),
        );
        let mut blocks = Vec::with_capacity(rows);
        let mut ordinals = Vec::with_capacity(rows);
        for length in lengths {
            let (block, ordinal) = self.posted.pop_front().expect("a length answers a position");
            if length.is_none() {
                return Err(DataFusionError::Execution(format!(
                    "indexed extrinsic {ordinal} has no source at block {block}"
                )));
            }
            blocks.push(block);
            ordinals.push(ordinal);
        }
        self.counters.rows.add(rows);
        if let Some(control) = &self.control {
            control.record_blocks(blocks.iter().copied());
            control.add_bytes_fetched(read);
        }
        let encoded = BinaryArray::new(offsets, Buffer::from_vec(values), None);
        let result = RecordBatch::try_new(
            schema::extrinsics(&Field::new("value", DataType::Binary, true)),
            vec![
                Arc::new(UInt32Array::from(ordinals)),
                Arc::new(UInt32Array::from(blocks)),
                Arc::new(BooleanArray::new(BooleanBuffer::new_unset(rows), None)),
                Arc::new(encoded),
            ],
        )?;
        Ok(Some(result))
    }
}

fn has_column(schema: &SchemaRef, name: &str) -> bool {
    schema.fields().iter().any(|field| field.name() == name)
}

fn posting_batch(
    schema: &SchemaRef,
    rows: usize,
    blocks: &ArrayRef,
    ordinals: &ArrayRef,
    times: Option<&ArrayRef>,
) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(schema.fields().len());
    for field in schema.fields() {
        let column = match field.name().as_str() {
            "block" => Arc::clone(blocks),
            "extrinsic" => Arc::clone(ordinals),
            "timestamp" => Arc::clone(times.expect("timestamp column was gathered")),
            other => {
                return Err(error::defect(&format!(
                    "unexpected index-only extrinsic column {other}"
                )));
            }
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )?)
}

/// Refuses a page with a row whose write block the store does not hold: the imported state writes
/// every value at its own block, `first`.
fn require_writes(page: &Page, first: u32) -> Result<()> {
    let early = page.blocks.iter().any(|block| *block < first);
    if early || page.seeded.is_some_and(|block| block != first) {
        return Err(DataFusionError::Execution(format!(
            "storage row has no held write; writes are held from block {first}"
        )));
    }
    Ok(())
}

pub(crate) struct PointRows {
    index: usize,
    client: Arc<Client>,
    entry: Entry,
    block: u32,
    targets: Peekable<vec::IntoIter<Target>>,
    /// The whole keys or the prefixes being read, and the last key read under the prefixes.
    keys: Vec<Vec<u8>>,
    exact: bool,
    after: Option<Vec<u8>>,
    columns: Columns,
    batch_size: NonZeroUsize,
    blocks: Option<BlockSet>,
    first_write: Option<u32>,
    counters: Counters,
    control: Option<Arc<StatementControl>>,
}

impl PointRows {
    pub(crate) const fn index(&self) -> usize {
        self.index
    }

    /// Hands `receive` the next rows, a column the scan does not read left empty, until it answers
    /// or the input ends.
    pub(crate) fn visit<T, Receive: for<'row> FnMut(&[Version<'row>]) -> Result<Option<T>>>(
        &mut self,
        mut receive: Receive,
    ) -> Result<Option<T>> {
        // Bound: each pass consumes one page of the finite targets until they end or receive
        // answers.
        loop {
            let Some((page, reads)) = self.read()? else { return Ok(None) };
            self.count_reads(reads)?;
            let count = usize::try_from(page.rows).expect("a page fits memory");
            self.counters.rows.add(count);
            if count == 0 {
                continue;
            }
            if let Some(control) = &self.control {
                match self.columns.blocks {
                    Provenance::Reported => control.record_blocks(page.blocks.iter().copied()),
                    Provenance::Applied => control.record_blocks([self.block]),
                }
            }
            if let Some(first) = self.first_write {
                require_writes(&page, first)?;
            }
            let mut versions = Vec::with_capacity(count);
            for row in 0..count {
                let key = page.keys.get(row).unwrap_or(&[]);
                let bytes = page.values.get(row).unwrap_or(&[]);
                let block = page.blocks.get(row).copied().unwrap_or(self.block);
                if self.blocks.as_ref().is_none_or(|asked| asked.contains(block)) {
                    let value = Some(StorageBytes { hashed: false, bytes });
                    versions.push(Version { key, block, value });
                }
            }
            if !versions.is_empty() {
                return receive(&versions);
            }
        }
    }

    /// The next page of the rows under the targets. Whole keys go out together, and so do prefixes.
    fn read(&mut self) -> Result<Option<(Page, Reads)>> {
        if self.keys.is_empty() {
            let Some(first) = self.targets.next() else { return Ok(None) };
            let mut bytes = first.key.len();
            self.exact = first.exact;
            self.keys.push(first.key);
            // Bound: each pass takes a target until the request is full.
            while self.keys.len() < self.batch_size.get()
                && let Some(target) = self.targets.next_if(|next| {
                    next.exact == self.exact
                        && bytes + next.key.len() <= boundary::MAX_REQUEST_BYTES / 2
                })
            {
                bytes += target.key.len();
                self.keys.push(target.key);
            }
        }
        if self.exact { self.read_keys() } else { self.read_prefixes() }
            .map(Some)
            .map_err(|error| error.into_error().at("storage"))
    }

    fn read_keys(&mut self) -> Result<(Page, Reads), Failure> {
        let keys = self.keys.iter();
        let (answers, reads) = self.client.point_pairs(
            self.entry.clone(),
            keys.map(|key| (Some(Bytes::copy_from_slice(key)), self.block)).collect(),
            false,
            self.columns.blocks,
        )?;
        let mut page = Page::default();
        let mut charge = Charge::default();
        let mut unread = Vec::new();
        // reason: the node answers every key sent.
        for (key, answer) in mem::take(&mut self.keys).into_iter().zip(answers) {
            match answer {
                Ok(Some(row)) => page.push(&row, &mut charge)?,
                Ok(None) => {}
                Err(Unread) => unread.push(key),
            }
        }
        self.keys = unread;
        Ok((page, reads))
    }

    fn read_prefixes(&mut self) -> Result<(Page, Reads), Failure> {
        let (mut page, reads) = self.client.as_of_rows(
            self.entry.clone(),
            self.block,
            self.keys.clone(),
            self.after.take(),
            self.columns,
            history::row_limit(self.batch_size),
        )?;
        self.after = page.after.take();
        if self.after.is_none() {
            self.keys.clear();
        }
        Ok((page, reads))
    }

    fn count_reads(&self, reads: Reads) -> Result<()> {
        if let Some(control) = &self.control {
            for read in &reads {
                control.record_point_file(&read.file);
            }
        }
        self.counters.count(reads, self.control.as_deref())
    }
}

/// What the native reads of one scan's inputs share.
pub(crate) struct Reading<'scan> {
    /// The task whose memory pool the reads charge.
    pub context: &'scan TaskContext,
    /// The scan the reads serve.
    pub scan: &'scan Scan,
    /// The read counters the scan reports.
    pub counters: Counters,
    /// The most rows in one read.
    pub batch_size: NonZeroUsize,
}

/// The native rows of `input`, the `index`th input of its source.
pub(crate) fn rows(
    index: usize,
    input: &Input,
    remaining: &mut BlockSet,
    reading: Reading<'_>,
) -> Result<Option<Source>> {
    let typed = input.typed.as_deref();
    let direction = reading.scan.reverse;
    let client = &reading.scan.source.client;
    match &input.read {
        Read::Missing { blocks: _ } => {
            Err(error::external("changes")(StoreError::MissingHistory {
                block: history::first(&remaining.hull(), direction),
            }))
        }
        Read::Range { kind, blocks: _ } => {
            crate::probe::reach(crate::probe::Site::BeforeHistory {
                config: reading.context.session_config(),
            });
            let rows = file_rows(index, input, kind, remaining, reading)?;
            Ok(Some(Source::File(Box::new(rows))))
        }
        Read::Indexed { postings: _, blocks: _ } => unreachable!("postings open with their run"),
        Read::Point { entry, block, blocks, provenance } => {
            let reported = matches!(provenance, Provenance::Reported);
            let targets = reading.scan.targets(entry, typed)?;
            if targets.is_empty() {
                return Ok(None);
            }
            let control = reading.context.session_config().get_extension::<StatementControl>();
            if reading.scan.counts()
                && let (Some(count), reads) = client
                    .live_rows(entry.clone(), *block)
                    .map_err(|error| error.into_error().at("storage"))?
            {
                let count = usize::try_from(count).expect("a count fits memory");
                if let Some(control) = &control
                    && count > 0
                {
                    control.record_blocks([*block]);
                }
                reading.counters.count(reads, control.as_deref())?;
                reading.counters.rows.add(count);
                return Ok(Some(Source::Counted(count)));
            }
            let first_write = if reported && typed.is_some() {
                Some(client.open().starting_state.clone().map_err(Failure::into_error)?)
            } else {
                None
            };
            let decoded = schema::batch_rows(&reading.scan.source.schema);
            let decoded = NonZeroUsize::new(decoded).expect("a batch decodes a row");
            Ok(Some(Source::Owned(Box::new(PointRows {
                index,
                client: Arc::clone(client),
                entry: entry.clone(),
                block: *block,
                targets: targets.into_iter().peekable(),
                keys: Vec::new(),
                exact: false,
                after: None,
                columns: reading.scan.columns(*provenance),
                batch_size: reading.batch_size.min(decoded),
                blocks: if reported { Some(blocks.clone()) } else { None },
                first_write,
                counters: reading.counters,
                control,
            }))))
        }
    }
}

/// The writes of `input` in the part of `remaining` that holds the first of them in reading order.
fn file_rows(
    index: usize,
    input: &Input,
    kind: &Storage,
    remaining: &mut BlockSet,
    reading: Reading<'_>,
) -> Result<FileRows> {
    let Reading { context, scan, counters, batch_size } = reading;
    let typed = input.typed.as_deref();
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
    let relation = if matches!(entry, Entry::Extrinsics) { "extrinsics" } else { "history" };
    let targets = scan.targets(entry, typed)?;
    let exact = targets.iter().all(|target| target.exact);
    let keys: Vec<_> = targets.into_iter().map(|target| target.key).collect();
    let sought = if keys.iter().map(Vec::len).sum::<usize>() > boundary::MAX_REQUEST_BYTES / 2 {
        // reason: a list that fills a request is left to the filter that named it.
        let sought = typed.map(|typed| typed.prefix.as_slice()).unwrap_or(&[]);
        Sought::Prefixes(vec![history::slot(entry, sought)])
    } else if exact {
        Sought::Keys(keys)
    } else {
        Sought::Prefixes(keys)
    };
    let storage_input = matches!(entry, Entry::Main(_) | Entry::Child(_))
        && typed.is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Storage(_)) && typed.removed.is_none()
        });
    let countable = storage_input && scan.fetch.is_none();
    let (wanted, rows) = if countable && scan.counts() {
        (Wanted::Count, batch_size)
    } else {
        (Wanted::Rows, batches::window(input, scan, batch_size))
    };
    let deliveries = Deliveries::open(
        &scan.source.client,
        kind.clone(),
        remaining,
        scan.reverse,
        sought,
        wanted,
        rows,
    )
    .map_err(|error| error.into_error().at(relation))?;
    let control = context.session_config().get_extension::<StatementControl>();
    Ok(FileRows {
        index,
        deliveries,
        wanted,
        delivery: Delivery {
            counters,
            control,
            removed: typed.and_then(|typed| typed.removed.clone()),
            countable,
        },
        last_block: None,
    })
}

/// The extrinsics `postings` name within `blocks`, read in the scan's order.
pub(crate) fn indexed_rows(
    index: usize,
    postings: &mut lookup::Prepared,
    blocks: RangeInclusive<u32>,
    members: &[Vec<u8>],
    reading: Reading<'_>,
) -> Result<Source> {
    let Reading { context, scan, counters, batch_size } = reading;
    let control = context.session_config().get_extension::<StatementControl>();
    let cursor = postings.enter(blocks, Some(Entry::Extrinsics), members, None, control.clone())?;
    Ok(Source::Indexed(Box::new(IndexedRows {
        index,
        client: Arc::clone(cursor.client()),
        cursor: cursor.grouped(scan.fetch, batch_size),
        posted: VecDeque::new(),
        counters,
        control,
    })))
}

/// Streams stored writes and removals of `entry`'s own key in `Forward` or `Reverse` order,
/// counting bytes and distinct blocks once into `StatementControl`.
pub(crate) struct KeyWrites {
    client: Arc<Client>,
    entry: Entry,
    /// The blocks no scan has entered.
    remaining: BlockSet,
    direction: Direction,
    deliveries: Option<Deliveries>,
    control: Option<Arc<StatementControl>>,
}

/// One stored write of a key: its block and optional raw bytes (`None` for a deletion).
pub(crate) struct KeyWrite {
    pub block: u32,
    pub bytes: Option<Vec<u8>>,
}

impl KeyWrites {
    /// The writes of the key of `entry` in `blocks`.
    pub(crate) fn new(
        client: Arc<Client>,
        entry: Entry,
        blocks: RangeInclusive<u32>,
        direction: Direction,
        control: Option<Arc<StatementControl>>,
    ) -> Self {
        let remaining = BlockSet::from(blocks);
        Self { client, entry, remaining, direction, deliveries: None, control }
    }

    /// Returns the next bounded delivery of writes of this key, or `None` once every one is read.
    pub(crate) fn next_batch(&mut self, bound: NonZeroUsize) -> Result<Option<Vec<KeyWrite>>> {
        let key = self.entry.prefix();
        // Bound: each pass takes a delivery or enters blocks until output or their end.
        loop {
            let next = match &mut self.deliveries {
                Some(deliveries) => {
                    deliveries.next(bound).map_err(|error| error.into_error().at("events"))?
                }
                None => None,
            };
            let Some(scan::Delivery { versions, read: _, reads, rest: _ }) = next else {
                if self.remaining.is_empty() {
                    return Ok(None);
                }
                let opened = Deliveries::open(
                    &self.client,
                    Storage::Changes(self.entry.clone()),
                    &mut self.remaining,
                    self.direction,
                    Sought::Keys(vec![Vec::from(key)]),
                    Wanted::Rows,
                    bound,
                );
                self.deliveries = Some(opened.map_err(|error| error.into_error().at("events"))?);
                continue;
            };
            if let Some(control) = &self.control {
                for read in reads {
                    control.add_bytes_fetched(read.bytes);
                }
            }
            let mut batch = Vec::new();
            for row in versions.iter() {
                if row.key != key {
                    continue;
                }
                let bytes = row.value.map(|value| Vec::from(value.bytes));
                batch.push(KeyWrite { block: row.block, bytes });
            }
            if let Some(control) = &self.control {
                control.record_blocks(batch.iter().map(|write| write.block));
            }
            if !batch.is_empty() {
                return Ok(Some(batch));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use shukuzo_store::file::Row;
    use shukuzo_store::file::raw::StorageRow as _;

    use super::*;

    fn page(row: &Row) -> Page {
        let mut page = Page::default();
        page.push(row, &mut Charge::default()).unwrap();
        page
    }

    #[test]
    fn only_the_imported_snapshot_carries_its_own_write_block() {
        let snapshot = |at| page(&Row::try_new(b"key", at, b"\x01\0\0\0\0", 64).unwrap().seed());
        require_writes(&snapshot(4092), 4092).unwrap();
        let error = require_writes(&snapshot(4093), 4092).unwrap_err();
        assert!(format!("{error}").contains("writes are held from block 4092"), "{error}");
    }

    #[test]
    fn writes_before_the_imported_state_are_refused() {
        let early = page(&Row::try_new(b"key", 4091, b"\x01\0\0\0\0", 64).unwrap());
        let error = require_writes(&early, 4092).unwrap_err();
        assert!(format!("{error}").contains("writes are held from block 4092"), "{error}");
    }
}
