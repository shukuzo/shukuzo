use core::iter::Peekable;
use core::mem;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::{BTreeSet, VecDeque};
use std::sync::Arc;
use std::vec;

use arrow::array::{BinaryArray, BooleanArray, RecordBatch, UInt32Array};
use arrow::buffer::{BooleanBuffer, Buffer, OffsetBuffer};
use arrow::datatypes::{DataType, Field};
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
use crate::boundary::{self, Client, Failure};
use crate::history::keys::Target;
use crate::history::{self, Capture, Input, Read, Scan, Typed};
use crate::session::control::StatementControl;
use crate::{error, lookup};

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

pub(crate) struct FileRows {
    index: usize,
    cursor: Capture,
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

    pub(crate) fn countable(&self) -> bool {
        self.delivery.countable
    }

    pub(crate) fn count_versions(&self, bound: NonZeroUsize) -> Result<Option<usize>> {
        let (count, reads) = self
            .cursor
            .client
            .count_storage(self.cursor.id, history::row_limit(bound))
            .map_err(|error| error.into_error().context("history"))?;
        self.count_reads(reads)?;
        let Ok(count) = count.map(usize::try_from).transpose() else {
            return Err(exhausted("row count"));
        };
        if let Some(count) = count {
            self.delivery.counters.rows.add(count);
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
            let batch = self.delivery.deliver(&rows, read, &mut self.last_block, &mut receive)?;
            if batch.is_some() {
                return Ok(batch);
            }
        }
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
        rows: &'row [boundary::scan::Version],
        read: usize,
        last_block: &mut Option<u32>,
        receive: &mut Receive,
    ) -> Result<Option<T>> {
        let versions = held(rows);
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

fn held(rows: &[boundary::scan::Version]) -> Vec<Version<'_>> {
    let mut versions = Vec::with_capacity(rows.len());
    for row in rows {
        let value = row
            .value
            .as_ref()
            .map(|(hashed, value)| StorageBytes { hashed: *hashed, bytes: value.as_slice() });
        versions.push(Version { key: &row.key, block: row.block, value });
    }
    versions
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

    /// How many of the next extrinsics, at least up to `bound`, are passed over unread; none once
    /// all are.
    pub(crate) fn count(&mut self, bound: NonZeroUsize) -> Result<Option<usize>> {
        let mut count: usize = 0;
        // Bound: consumes one block's postings per pass until `bound` is reached or the cursor ends.
        while count < bound.get() {
            let Some(group) = self.cursor.next_group()? else { break };
            count += group.rows.len();
        }
        if count == 0 {
            return Ok(None);
        }
        self.counters.rows.add(count);
        Ok(Some(count))
    }

    /// The raw bodies of the next extrinsics, bounded by `bound` rows and `BATCH_BYTES`; none once
    /// all are read.
    pub(crate) fn bodies(&mut self, bound: NonZeroUsize) -> Result<Option<RecordBatch>> {
        let direction = self.cursor.direction();
        // Bound: consumes one block's postings per pass until the row limit is reached.
        while self.posted.len() < bound.get()
            && let Some(lookup::Group { block, rows }) = self.cursor.next_group()?
        {
            let positions = lookup::ordered(rows, direction).map(|posting| (block, posting.index));
            self.posted.extend(positions);
        }
        if self.posted.is_empty() {
            return Ok(None);
        }
        let bodies = match &self.bodies {
            Some(bodies) => bodies,
            None => self.bodies.insert(Capture::history(
                &self.client,
                &Entry::Extrinsics,
                self.blocks.clone(),
                "indexed body",
            )?),
        };
        let (lengths, values, read) = self
            .client
            .extrinsics(bodies.id, self.posted.iter().copied().collect())
            .map_err(|error| error.into_error().context("indexed body"))?;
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
    provenance: Provenance,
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
            let (mut keys, mut values) = (page.keys.iter(), page.values.iter());
            let mut blocks = page.blocks.iter();
            let mut versions = Vec::with_capacity(count);
            for _ in 0..count {
                let key = keys.next().unwrap_or_default();
                let bytes = values.next().unwrap_or_default();
                let block = blocks.next().copied().unwrap_or(self.block);
                if self.blocks.as_ref().is_none_or(|blocks| blocks.contains(block)) {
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
            .map_err(|error| error.into_error().context("storage"))
    }

    fn read_keys(&mut self) -> Result<(Page, Reads), Failure> {
        let keys = self.keys.iter();
        let (answers, reads) = self.client.point_pairs(
            self.entry.clone(),
            keys.map(|key| (Some(Bytes::copy_from_slice(key)), self.block)).collect(),
            false,
            self.provenance,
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
            self.provenance,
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
            let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
            crate::probe::reach(crate::probe::Site::BeforeHistory {
                config: reading.context.session_config(),
            });
            let relation =
                if matches!(entry, Entry::Extrinsics) { "extrinsics" } else { "history" };
            let (captured, covered) =
                Capture::entered(client, entry, remaining, direction, relation)?;
            let blocks = remaining.take(usize::MAX, &covered, direction);
            let targets = reading.scan.targets(entry, typed)?;
            if targets.is_empty() || !has_writes(client, typed, &blocks.hull())? {
                client
                    .require(captured.id, BTreeSet::from([entry.clone()]), blocks.hull())
                    .map_err(|error| error.into_error().context("history"))?;
                return Ok(None);
            }
            let input = FileInput { index, view: &captured, kind, typed, targets };
            file_rows(input, blocks, reading).map(Some)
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
                    .map_err(|error| error.into_error().context("storage"))?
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
                provenance: *provenance,
                targets: targets.into_iter().peekable(),
                keys: Vec::new(),
                exact: false,
                after: None,
                columns: reading.scan.columns(),
                batch_size: reading.batch_size.min(decoded),
                blocks: if reported { Some(blocks.clone()) } else { None },
                first_write,
                counters: reading.counters,
                control,
            }))))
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
    targets: Vec<Target>,
}

fn file_rows(input: FileInput<'_>, blocks: BlockSet, reading: Reading<'_>) -> Result<Source> {
    let FileInput { index, view, kind, typed, targets } = input;
    let Reading { context, scan, counters, batch_size: _ } = reading;
    let (Storage::Changes(entry) | Storage::Snapshot(entry)) = kind;
    let relation = if matches!(entry, Entry::Extrinsics) { "extrinsics" } else { "history" };
    let direction = scan.reverse;
    let mut prefixes: Vec<_> = targets.into_iter().map(|target| target.key).collect();
    // reason: a list that fills a request is left to the filter that named it.
    if prefixes.iter().map(Vec::len).sum::<usize>() > boundary::MAX_REQUEST_BYTES / 2 {
        let sought = typed.map(|typed| typed.prefix.as_slice()).unwrap_or_default();
        prefixes = vec![history::slot(entry, sought)];
    }
    let whole = prefixes.iter().any(|prefix| prefix == history::entry_prefix(entry));
    let prefixes = if whole { None } else { Some(prefixes) };
    let cursor = view.scan(kind.clone(), blocks, direction, prefixes, relation)?;
    let storage_input = matches!(entry, Entry::Main(_) | Entry::Child(_))
        && typed.is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Storage(_)) && typed.removed.is_none()
        });
    let countable = storage_input && scan.fetch.is_none();
    let control = context.session_config().get_extension::<StatementControl>();
    let reader = Box::new(FileRows {
        index,
        cursor,
        delivery: Delivery {
            counters,
            control,
            removed: typed.and_then(|typed| typed.removed.clone()),
            countable,
        },
        last_block: None,
    });
    Ok(Source::File(reader))
}

/// The extrinsics `postings` name within `blocks`, read in the scan's order.
pub(crate) fn indexed_rows(
    index: usize,
    postings: &mut lookup::Prepared,
    blocks: RangeInclusive<u32>,
    member: Option<&[u8]>,
    reading: Reading<'_>,
) -> Result<Source> {
    let Reading { context, scan: _, counters, batch_size: _ } = reading;
    let control = context.session_config().get_extension::<StatementControl>();
    let cursor = postings.enter(blocks, Some(Entry::Extrinsics), member, control.clone())?;
    let (client, covered) = cursor.source();
    Ok(Source::Indexed(Box::new(IndexedRows {
        index,
        client,
        blocks: covered,
        bodies: None,
        cursor: cursor.grouped(),
        posted: VecDeque::new(),
        counters,
        control,
    })))
}

/// Streams stored writes and removals of `entry`'s own key across D1 sub-spans in `Forward` or
/// `Reverse` order, counting bytes and distinct blocks once into `StatementControl`.
pub(crate) struct KeyWrites {
    captured: Capture,
    entry: Entry,
    direction: Direction,
    spans: Vec<RangeInclusive<u32>>,
    cursor: Option<Capture>,
    control: Option<Arc<StatementControl>>,
}

/// Opens a bounded D1 write stream for the key of `entry` across `blocks`.
pub(crate) fn key_writes(
    captured: Capture,
    entry: Entry,
    blocks: RangeInclusive<u32>,
    direction: Direction,
    control: Option<Arc<StatementControl>>,
) -> Result<KeyWrites> {
    let mut spans = if blocks.is_empty() {
        Vec::new()
    } else {
        captured
            .client
            .key_write_ranges(entry.clone(), Vec::from(history::entry_prefix(&entry)), blocks)
            .map_err(|error| error.into_error().context("events"))?
    };
    if direction == Direction::Forward {
        spans.reverse();
    }
    Ok(KeyWrites { captured, entry, direction, spans, cursor: None, control })
}

/// One stored write of a key: its block and optional raw bytes (`None` for a deletion).
pub(crate) struct KeyWrite {
    pub block: u32,
    pub bytes: Option<Vec<u8>>,
}

impl KeyWrites {
    /// Returns the next bounded delivery of writes of this key, or `None` when every D1 sub-span
    /// has ended.
    pub(crate) fn next_batch(&mut self, bound: NonZeroUsize) -> Result<Option<Vec<KeyWrite>>> {
        let key = self.entry.prefix();
        // Bound: each pass takes a delivery or enters blocks until output or their end.
        loop {
            if self.cursor.is_none() {
                let Some(span) = self.spans.pop() else { return Ok(None) };
                let cursor = self.captured.scan(
                    Storage::Changes(self.entry.clone()),
                    BlockSet::from(span),
                    self.direction,
                    Some(vec![Vec::from(key)]),
                    "events",
                )?;
                self.cursor = Some(cursor);
            }
            let Some(cursor) = self.cursor.as_mut() else { return Ok(None) };
            let (rows, progress) = cursor
                .client
                .visit(cursor.id, history::row_limit(bound))
                .map_err(|error| error.into_error().context("events"))?;
            if let Some(control) = &self.control {
                for read in progress.reads {
                    control.add_bytes_fetched(read.bytes);
                }
            }
            let mut batch = Vec::new();
            for row in rows {
                if row.key != key {
                    continue;
                }
                let bytes = row.value.map(|(_, bytes)| bytes);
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
