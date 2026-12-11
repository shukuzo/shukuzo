use crate::relation::{Exact, Span, span};
use crate::session::Depth;
use crate::tables::Statement;
use crate::{error::external, status, table};
use arrow::array::{
    ArrayRef, BinaryBuilder, FixedSizeBinaryArray, RecordBatch, RecordBatchOptions, UInt64Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use core::hash::{BuildHasher, Hash};
use core::ops::{Bound, RangeInclusive};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::estimate_memory_size;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use shukuzo_core::merkle::{Entry, Key};
use shukuzo_store::SeedableRandomState;
use shukuzo_store::import::History;
use sp_core::H256;
use sp_core::storage::ChildInfo;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

mod batches;
mod differences;
mod intervals;
mod read;

type Entries = Vec<(Entry, RangeInclusive<u32>)>;

/// The raw `state` relation: each entry's value intervals over the requested range.
pub(crate) fn table(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
) -> Result<(RangeInclusive<u32>, ViewTable)> {
    let history = statement.captured();
    history.require_states(&blocks).map_err(external("state"))?;
    let (entries, allocation) = entries(statement, &history, &blocks)?;
    let selection = Arc::new(allocation.new_empty());
    let source = StateTable {
        hasher: *statement.tables.store.hasher(),
        prefix: Arc::from([]),
        child: Arc::from([]),
        until: u32::MAX,
        selection,
        history,
        entries,
        allocation,
        output: Output::Intervals(statement.tables.store.chain().genesis().hash()),
        schema: crate::storage::fields(),
        fetch: None,
    };
    Ok((blocks.clone(), view(statement, source, blocks)?))
}

/// `storage_diff(a, b)`: the keys written after `a` whose value at `b` differs from their value at `a`.
pub(crate) fn diff(
    statement: &Statement,
    blocks: RangeInclusive<u32>,
) -> Result<(RangeInclusive<u32>, ViewTable)> {
    let history = statement.captured();
    history.require_states(&blocks).map_err(external("storage_diff"))?;
    if blocks.start() < blocks.end() {
        let writes = (*blocks.start() + 1)..=*blocks.end();
        if let Some(first) = crate::tables::first_unheld(&writes, history.writes()) {
            return Err(DataFusionError::Plan(format!(
                "storage_diff cannot read writes at block {first}; held intervals {:?}",
                history.writes()
            )));
        }
    }
    let (entries, allocation) = entries(statement, &history, &blocks)?;
    let selection = Arc::new(allocation.new_empty());
    let source = StateTable {
        hasher: *statement.tables.store.hasher(),
        prefix: Arc::from([]),
        child: Arc::from([]),
        until: u32::MAX,
        selection,
        history,
        entries,
        allocation,
        output: Output::Diff,
        schema: Arc::new(Schema::new(vec![
            Field::new("child_trie_key", DataType::Binary, false),
            Field::new("key", DataType::Binary, false),
            Field::new("previous_value", DataType::Binary, true),
            Field::new("value", DataType::Binary, true),
        ])),
        fetch: None,
    };
    Ok((blocks.clone(), view(statement, source, blocks)?))
}

/// Every storage entry the capture holds, assigned the already checked read range.
fn entries(
    statement: &Statement,
    history: &History,
    blocks: &RangeInclusive<u32>,
) -> Result<(Arc<Entries>, Arc<MemoryReservation>)> {
    let allocation = Arc::new(MemoryConsumer::new("state entries").register(&statement.pool));
    let (held, _charge) = history.entries(blocks).map_err(external("state"))?;
    let mut bytes = size_of::<Vec<(Entry, RangeInclusive<u32>)>>() + 2 * size_of::<usize>();
    for entry in &held {
        let Some(grown) = parity_scale_codec::Encode::encoded_size(entry)
            .checked_add(size_of::<(Entry, RangeInclusive<u32>)>())
            .and_then(|each| bytes.checked_add(each))
        else {
            return Err(overflow());
        };
        bytes = grown;
    }
    allocation.try_grow(bytes)?;
    let entries = held.into_iter().map(|entry| (entry, blocks.clone())).collect();
    Ok((Arc::new(entries), allocation))
}

fn overflow() -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from("state entry capacity overflow"))
}

/// The SDK trie name: empty for the main trie, the prefixed storage key for a default child trie.
pub(crate) fn trie(entry: &Entry) -> Vec<u8> {
    match entry {
        Entry::Child(key) => {
            Vec::from(ChildInfo::new_default(key).prefixed_storage_key().as_slice())
        }
        Entry::Main(Key::Prefix(_) | Key::Short(_) | Key::ChildRoots)
        | Entry::Extrinsics
        | Entry::Index(_) => Vec::new(),
    }
}

fn view(
    statement: &Statement,
    source: StateTable,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    let plan =
        LogicalPlanBuilder::scan("state", provider_as_source(Arc::new(source)), None)?.build()?;
    status::raw_table(statement, plan, None, blocks)
}

/// Folds each entry's rows in block order, one entry at a time, holding only each key's latest
/// value; the working set is one entry's state rather than its history or every entry's.
#[derive(Clone)]
struct StateTable {
    hasher: SeedableRandomState,
    prefix: Arc<[u8]>,
    child: Arc<[Span<Arc<[u8]>>]>,
    until: u32,
    selection: Arc<MemoryReservation>,
    history: Arc<History>,
    entries: Arc<Entries>,
    allocation: Arc<MemoryReservation>,
    output: Output,
    schema: SchemaRef,
    fetch: Option<usize>,
}

#[derive(Clone)]
enum Output {
    /// Half-open value intervals clamped to the range, labelled with the chain identity.
    Intervals(H256),
    /// Values at the range's first and last block for keys written after its first block.
    Diff,
}

/// A column of a state relation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Column {
    Genesis(H256),
    Trie,
    Key,
    From,
    To,
    Old,
    Value,
}

impl Output {
    /// The relation's columns, in the order of its schema.
    fn columns(&self) -> Vec<Column> {
        match self {
            Self::Intervals(genesis) => vec![
                Column::Genesis(*genesis),
                Column::Trie,
                Column::Key,
                Column::From,
                Column::To,
                Column::Value,
            ],
            Self::Diff => vec![Column::Trie, Column::Key, Column::Old, Column::Value],
        }
    }
}

impl fmt::Debug for StateTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StateTable").field("entries", &self.entries.len()).finish_non_exhaustive()
    }
}

#[tonic::async_trait]
impl TableProvider for StateTable {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|filter| pushdown(&self.output, filter)).collect())
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let prefix = key_prefix(filters);
        let selection = Arc::new(
            MemoryConsumer::new("state selection").register(&state.runtime_env().memory_pool),
        );
        let child = child_spans(filters, prefix.len(), &selection)?;
        let columns = self.output.columns();
        let (schema, columns): (_, Arc<[Column]>) = match projection {
            Some(projection) => (
                Arc::new(self.schema.project(projection)?),
                projection.iter().filter_map(|index| columns.get(*index).copied()).collect(),
            ),
            None => (Arc::clone(&self.schema), Arc::from(columns)),
        };
        let source = Self {
            hasher: self.hasher,
            prefix: Arc::from(prefix),
            child: Arc::from(child),
            until: if matches!(self.output, Output::Intervals(_)) {
                filters.iter().filter_map(until).fold(u32::MAX, u32::min)
            } else {
                self.until
            },
            selection,
            history: Arc::clone(&self.history),
            entries: Arc::clone(&self.entries),
            allocation: Arc::clone(&self.allocation),
            output: self.output.clone(),
            schema: Arc::clone(&schema),
            fetch: limit,
        };
        let blocks =
            source.entries.first().map(|(_, span)| *span.start()..=(*span.end()).min(source.until));
        let large =
            blocks.is_some_and(|kept| table::block_count(&kept) >= table::MIN_PARALLEL_WORK);
        let unrestricted = source.prefix.is_empty() && source.child.is_empty();
        let partitions = if large && limit.is_none() && unrestricted {
            table::partitions(
                u64::try_from(source.entries.len()).expect("an entry count fits u64"),
                state.config_options().execution.target_partitions,
            )
        } else {
            1
        };
        Ok(Arc::new(Scan {
            fold: source,
            columns,
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(partitions),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

/// The prefix that every key `filters` admit starts with.
fn key_prefix(filters: &[Expr]) -> &[u8] {
    let mut first: Option<&[u8]> = None;
    let mut last: Option<&[u8]> = None;
    for (Span { low, high }, _) in
        filters.iter().filter_map(|filter| span(filter, "key", bytes, Depth::ROOT))
    {
        if let Bound::Included(low) | Bound::Excluded(low) = low {
            first = Some(match first {
                Some(value) => value.max(low),
                None => low,
            });
        }
        if let Bound::Included(high) | Bound::Excluded(high) = high {
            last = Some(match last {
                Some(value) => value.min(high),
                None => high,
            });
        }
    }
    match (first, last) {
        (Some(first), Some(last)) => {
            // reason: the common prefix of two bounds ends where the shorter one does.
            let common = first.iter().zip(last).take_while(|(left, right)| left == right).count();
            first.get(..common).expect("the common prefix lies within the first bound")
        }
        _ => &[],
    }
}

fn bytes(expr: &Expr) -> Option<&[u8]> {
    if let Expr::Literal(ScalarValue::Binary(Some(value)), _) = expr { Some(value) } else { None }
}

/// The child trie key spans `filters` bound, once `selection` admits them with a key prefix of
/// `prefix` bytes.
fn child_spans(
    filters: &[Expr],
    prefix: usize,
    selection: &MemoryReservation,
) -> Result<Vec<Span<Arc<[u8]>>>> {
    let mut bytes = prefix;
    let mut count = 0;
    for Span { low, high } in filters.iter().filter_map(exact_child_span) {
        count += 1;
        bytes += 2 * size_of::<Span<Arc<[u8]>>>()
            + [low, high]
                .iter()
                .map(|bound| match bound {
                    Bound::Included(value) | Bound::Excluded(value) => value.len(),
                    Bound::Unbounded => 0,
                })
                .sum::<usize>();
    }
    selection.try_grow(bytes)?;
    let mut child = Vec::with_capacity(count);
    child.extend(
        filters
            .iter()
            .filter_map(exact_child_span)
            .map(|Span { low, high }| Span { low: low.map(Arc::from), high: high.map(Arc::from) }),
    );
    Ok(child)
}

/// Exact child-trie bounds only; a hull would admit tries lying between listed keys.
fn exact_child_span(filter: &Expr) -> Option<Span<&[u8]>> {
    let (bounds, Exact::Yes) = span(filter, "child_trie_key", bytes, Depth::ROOT)? else {
        return None;
    };
    Some(bounds)
}

/// How much of `filter` the source enforces: exactly the trie names, inexactly the key bounds and
/// the upper interval end.
fn pushdown(output: &Output, filter: &Expr) -> TableProviderFilterPushDown {
    if exact_child_span(filter).is_some() {
        TableProviderFilterPushDown::Exact
    } else if span(filter, "key", bytes, Depth::ROOT).is_some()
        || matches!(output, Output::Intervals(_)) && until(filter).is_some()
    {
        TableProviderFilterPushDown::Inexact
    } else {
        TableProviderFilterPushDown::Unsupported
    }
}

/// The value of a `u64` literal.
#[expect(clippy::wildcard_enum_match_arm, reason = "other expressions are not literals")]
fn number(expr: &Expr) -> Option<u64> {
    match expr {
        Expr::Literal(ScalarValue::UInt64(Some(value)), _) => Some(*value),
        _ => None,
    }
}

/// A transition at this block closes every interval whose end can pass the upper bound.
fn until(filter: &Expr) -> Option<u32> {
    let (bounds, _) = span(filter, "to_block", number, Depth::ROOT)?;
    let value = match bounds.high {
        Bound::Included(value) => value,
        Bound::Excluded(value) => value.saturating_sub(1),
        Bound::Unbounded => return None,
    };
    Some(u32::try_from(value.min(u64::from(u32::MAX))).expect("the bound is clamped to a u32"))
}

/// The counts of one execution of a fold, which `EXPLAIN ANALYZE` shows.
pub(crate) struct Counters {
    /// Entries whose sources the fold opened, one for each range they are read over.
    pub entries: Count,
    /// Change files and open changes read.
    pub changes: Count,
    /// Snapshots read.
    pub snapshots: Count,
    /// Files read.
    pub files: Count,
    /// Payloads decoded.
    pub payloads: Count,
    /// Payloads taken from the store's cache.
    pub cached: Count,
    /// Stored rows read.
    pub rows: Count,
    /// The last block read.
    pub last_block: Gauge,
}

impl Counters {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            entries: MetricBuilder::new(metrics).counter("entries_read", partition),
            changes: MetricBuilder::new(metrics).counter("changes_read", partition),
            snapshots: MetricBuilder::new(metrics).counter("snapshots_read", partition),
            files: MetricBuilder::new(metrics).counter("files_read", partition),
            payloads: MetricBuilder::new(metrics).counter("payloads_read", partition),
            cached: MetricBuilder::new(metrics).counter("payloads_cached", partition),
            rows: MetricBuilder::new(metrics).counter("rows_read", partition),
            last_block: MetricBuilder::new(metrics).gauge("last_block_read", partition),
        }
    }
}

/// The plan of a fold, with a disjoint range of entries per partition.
#[derive(Debug)]
struct Scan {
    /// The fold, whose schema is the projected one.
    fold: StateTable,
    /// The projected columns, in the order of that schema.
    columns: Arc<[Column]>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if matches!(t, DisplayFormatType::Verbose) {
            return write!(
                f,
                "State: entries={}, partitions={}",
                self.fold.entries.len(),
                self.properties.partitioning.partition_count()
            );
        }
        write!(f, "State")
    }
}

impl ExecutionPlan for Scan {
    fn name(&self) -> &str {
        "State"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn with_new_children(
        // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(String::from("State has no inputs")));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        _function: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let count = self.properties.partitioning.partition_count();
        if partition >= count {
            return Err(DataFusionError::Internal(format!(
                "state partition {partition} outside {count}"
            )));
        }
        let work = u64::try_from(self.fold.entries.len()).expect("an entry count fits u64");
        let entries = table::partition(work, partition, count);
        let first = usize::try_from(entries.start).expect("an entry belongs to the input");
        let end = usize::try_from(entries.end).expect("entry bounds fit the input");
        let batch_size = context.session_config().batch_size();
        let execution = batches::Execution {
            source: self.fold.clone(),
            entries: first..end,
            working: MemoryConsumer::new("state").register(context.memory_pool()),
            counters: Arc::new(Counters::new(&self.metrics, partition)),
            columns: Arc::clone(&self.columns),
        };
        let stream = table::stream(
            "state output",
            Arc::clone(&self.fold.schema),
            context,
            move |output, active| {
                Ok(batches::batches(execution, batch_size, Arc::clone(output), active))
            },
        );
        Ok(make_cooperative(stream))
    }
}

// reason: growth admission keeps conservative DataFusion table estimates until the fold ends.
const HASH_ADMISSION_HEADROOM: usize = 2;
const HASH_ADMISSION_MIN_ELEMENTS: usize = 8;

fn reserve<K: Eq + Hash, V, S: BuildHasher>(
    map: &mut HashMap<K, V, S>,
    additional: usize,
    working: &MemoryReservation,
) -> Result<()> {
    if additional <= map.capacity() - map.len() {
        return Ok(());
    }
    let Some(headroom) = map
        .len()
        .checked_add(additional)
        .and_then(|count| count.checked_mul(HASH_ADMISSION_HEADROOM))
    else {
        return Err(DataFusionError::ResourcesExhausted(String::from(
            "state hash table admission overflow",
        )));
    };
    let elements = headroom.max(HASH_ADMISSION_MIN_ELEMENTS);
    let bytes = estimate_memory_size::<(K, V)>(elements, size_of::<HashMap<K, V, S>>())?;
    working.try_grow(bytes)?;
    map.try_reserve(additional)
        .map_err(|error| external("state")(crate::error::SqlError::ReserveRows(error)))?;
    Ok(())
}

/// Each key's latest row while an entry is folded.
struct Keys {
    latest: HashMap<Arc<[u8]>, Latest, SeedableRandomState>,
    absent: Vec<u32>,
}

struct Latest {
    block: u32,
    value: Option<Box<[u8]>>,
}

impl Latest {
    /// Replaces the value from `block`, returning the replaced interval's start and value.
    fn transition(&mut self, block: u32, value: Option<Box<[u8]>>) -> (u32, Option<Box<[u8]>>) {
        let previous = core::mem::replace(&mut self.value, value);
        (core::mem::replace(&mut self.block, block), previous)
    }
}

impl Keys {
    fn admit(
        &mut self,
        rows: usize,
        bytes: usize,
        payload: &MemoryReservation,
        working: &MemoryReservation,
    ) -> Result<()> {
        payload.try_grow(bytes)?;
        if let Err(error) = reserve(&mut self.latest, rows, working) {
            payload.shrink(bytes);
            return Err(error);
        }
        Ok(())
    }

    fn step(
        &mut self,
        key: &[u8],
        block: u32,
        value: Option<&[u8]>,
        mut interval: impl FnMut(Arc<[u8]>, u32, u32, Option<Box<[u8]>>),
    ) -> usize {
        let value = value.map(Box::<[u8]>::from);
        let Some((owned, _)) = self.latest.get_key_value(key) else {
            let _ = self.latest.insert(Arc::from(key), Latest { block, value });
            return 0;
        };
        let owned = Arc::clone(owned);
        let latest = self.latest.get_mut(key).expect("the key was found in this map");
        // reason: an inventory-proven empty entry ends every present value at its first empty
        // block; the key stays absent until its next write.
        if latest.value.is_some()
            && let Some(point) = self
                .absent
                .get(self.absent.partition_point(|point| *point <= latest.block))
                .filter(|point| **point < block)
        {
            let (from, previous) = latest.transition(*point, None);
            interval(Arc::clone(&owned), from, *point, previous);
        }
        let (from, previous) = latest.transition(block, value);
        interval(owned, from, block, previous);
        key.len()
    }
}

/// The bytes `value` holds; a deletion or absent value holds none.
pub(crate) fn payload_len(value: Option<&[u8]>) -> usize {
    match value {
        Some(bytes) => bytes.len(),
        None => 0,
    }
}

/// One output row; a batch keeps the columns its scan projects.
struct Row<'row> {
    trie: &'row [u8],
    key: &'row [u8],
    from: u64,
    to: u64,
    old: Option<&'row [u8]>,
    value: Option<&'row [u8]>,
}

impl Row<'_> {
    /// The bytes the row holds in `column`; none for a deletion and for the columns of other types.
    const fn bytes(&self, column: &Column) -> Option<&[u8]> {
        match column {
            Column::Trie => Some(self.trie),
            Column::Key => Some(self.key),
            Column::Old => self.old,
            Column::Value => self.value,
            Column::Genesis(_) | Column::From | Column::To => None,
        }
    }
}

/// Output columns accumulated until a batch is full; a scan fills only the columns it projects.
struct Columns {
    tries: BinaryBuilder,
    keys: BinaryBuilder,
    starts: Vec<u64>,
    stops: Vec<u64>,
    olds: BinaryBuilder,
    values: BinaryBuilder,
    rows: usize,
    bytes: usize,
}

impl Columns {
    fn append(&mut self, column: &Column, row: &Row<'_>) {
        match column {
            Column::Genesis(_) => {}
            Column::Trie => self.tries.append_value(row.trie),
            Column::Key => self.keys.append_value(row.key),
            Column::From => self.starts.push(row.from),
            Column::To => self.stops.push(row.to),
            Column::Old => self.olds.append_option(row.old),
            Column::Value => self.values.append_option(row.value),
        }
    }

    /// The array of `column` over the rows appended so far.
    fn finish(&mut self, column: &Column) -> Result<ArrayRef> {
        Ok(match column {
            Column::Genesis(genesis) => {
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    core::iter::repeat_n(Some(genesis.as_bytes()), self.rows),
                    32,
                )?)
            }
            Column::Trie => Arc::new(self.tries.finish()),
            Column::Key => Arc::new(self.keys.finish()),
            Column::From => Arc::new(UInt64Array::from(core::mem::take(&mut self.starts))),
            Column::To => Arc::new(UInt64Array::from(core::mem::take(&mut self.stops))),
            Column::Old => Arc::new(self.olds.finish()),
            Column::Value => Arc::new(self.values.finish()),
        })
    }
}

struct Batches<'borrowed> {
    output: &'borrowed Output,
    schema: &'borrowed SchemaRef,
    columns: &'borrowed [Column],
    rows: usize,
    open: Option<Columns>,
    memory: &'borrowed MemoryReservation,
    used: usize,
    capacity: usize,
}

// reason: Vec growth doubles kept payload and offsets; Arrow validity buffers round to
// 64 bytes. The first charge covers empty offsets and bitmap minima before construction.
const OUTPUT_BASE_BYTES: usize = 512;
const OUTPUT_ROW_BYTES: usize = 128;

impl Batches<'_> {
    fn admit(&mut self, bytes: usize) -> Result<&mut Columns> {
        let Some(bytes) =
            bytes.checked_mul(2).and_then(|bytes| bytes.checked_add(OUTPUT_ROW_BYTES)).and_then(
                |bytes| bytes.checked_add(if self.open.is_none() { OUTPUT_BASE_BYTES } else { 0 }),
            )
        else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "state output admission overflow",
            )));
        };
        let Some(used) = self.used.checked_add(bytes) else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "state output admission overflow",
            )));
        };
        if used > self.capacity {
            let Some(capacity) = used.checked_next_power_of_two() else {
                return Err(DataFusionError::ResourcesExhausted(String::from(
                    "state output admission overflow",
                )));
            };
            self.memory.try_resize(capacity)?;
            self.capacity = capacity;
        }
        self.used = used;
        Ok(self.open.get_or_insert_with(|| Columns {
            tries: BinaryBuilder::with_capacity(0, 0),
            keys: BinaryBuilder::with_capacity(0, 0),
            starts: Vec::new(),
            stops: Vec::new(),
            olds: BinaryBuilder::with_capacity(0, 0),
            values: BinaryBuilder::with_capacity(0, 0),
            rows: 0,
            bytes: 0,
        }))
    }

    /// Appends the projected columns of `row`, charging only the bytes they hold.
    fn push(&mut self, row: &Row<'_>) -> Result<()> {
        let projected = self.columns;
        let size = projected.iter().map(|column| payload_len(row.bytes(column))).sum();
        let columns = self.admit(size)?;
        for column in projected {
            columns.append(column, row);
        }
        columns.rows += 1;
        columns.bytes += size;
        Ok(())
    }

    /// Appends the interval `from..to` of `key` clamped to the range from `first`, where it
    /// reaches the range.
    fn interval(
        &mut self,
        trie: &[u8],
        key: &[u8],
        from: u32,
        to: u64,
        first: u32,
        value: Option<&[u8]>,
    ) -> Result<()> {
        if !matches!(self.output, Output::Intervals(_)) || to <= u64::from(first) {
            return Ok(());
        }
        let from = u64::from(from.max(first));
        self.push(&Row { trie, key, from, to, old: None, value })
    }

    fn change(
        &mut self,
        trie: &[u8],
        key: &[u8],
        old: Option<&[u8]>,
        value: Option<&[u8]>,
    ) -> Result<()> {
        self.push(&Row { trie, key, from: 0, to: 0, old, value })
    }

    fn remaining(&self) -> usize {
        match &self.open {
            Some(columns) => self.rows.saturating_sub(columns.rows),
            None => self.rows,
        }
    }

    fn ready(&self) -> bool {
        self.open
            .as_ref()
            .is_some_and(|columns| columns.rows >= self.rows || columns.bytes >= table::BATCH_BYTES)
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>> {
        let Some(mut columns) = self.open.take() else { return Ok(None) };
        let mut arrays = Vec::with_capacity(self.columns.len());
        for column in self.columns {
            arrays.push(columns.finish(column)?);
        }
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(columns.rows)),
        )?;
        self.memory.try_resize(batch.get_array_memory_size())?;
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests;
