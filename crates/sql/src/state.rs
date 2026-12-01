use crate::relation::comparison;
use crate::session::Depth;
use crate::tables::Statement;
use crate::{error::external, status, table};
use arrow::array::{
    ArrayBuilder as _, ArrayRef, BinaryBuilder, FixedSizeBinaryArray, RecordBatch, UInt64Array,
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
use datafusion::logical_expr::{
    Expr, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, Gauge, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt as _;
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

/// The lower and upper bound of a byte range.
struct Span<T> {
    low: Bound<T>,
    high: Bound<T>,
}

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
        let source = Self {
            hasher: self.hasher,
            prefix: Arc::from(prefix),
            child: Arc::from(child),
            until: if matches!(self.output, Output::Intervals(_)) {
                filters
                    .iter()
                    .filter_map(|filter| until(filter, Depth::ROOT))
                    .fold(u32::MAX, u32::min)
            } else {
                self.until
            },
            selection,
            history: Arc::clone(&self.history),
            entries: Arc::clone(&self.entries),
            allocation: Arc::clone(&self.allocation),
            output: self.output.clone(),
            schema: Arc::clone(&self.schema),
            fetch: limit,
        };
        let schema = match projection {
            Some(projection) => Arc::new(self.schema.project(projection)?),
            None => Arc::clone(&self.schema),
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
            projection: projection.cloned(),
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
    for Span { low, high } in filters.iter().filter_map(|filter| bounds(filter, "key")) {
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
    for Span { low, high } in filters.iter().filter_map(|filter| bounds(filter, "child_trie_key")) {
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
            .filter_map(|filter| bounds(filter, "child_trie_key"))
            .map(|Span { low, high }| Span { low: low.map(Arc::from), high: high.map(Arc::from) }),
    );
    Ok(child)
}

/// Byte bounds supply a prefix seek; only trie names are completely enforced at source selection.
#[expect(clippy::wildcard_enum_match_arm, reason = "other predicates stay with DataFusion")]
fn bounds<'filter>(filter: &'filter Expr, name: &str) -> Option<Span<&'filter [u8]>> {
    let (low, high) = match filter {
        Expr::BinaryExpr(expr) => {
            let (column, op, value) = comparison(expr)?;
            if column.name != name {
                return None;
            }
            let value = bytes(value)?;
            match op {
                Operator::Eq => (Bound::Included(value), Bound::Included(value)),
                Operator::Lt => (Bound::Unbounded, Bound::Excluded(value)),
                Operator::LtEq => (Bound::Unbounded, Bound::Included(value)),
                Operator::Gt => (Bound::Excluded(value), Bound::Unbounded),
                Operator::GtEq => (Bound::Included(value), Bound::Unbounded),
                _ => return None,
            }
        }
        Expr::Between(expr) if !expr.negated && is_column(&expr.expr, name) => {
            (Bound::Included(bytes(&expr.low)?), Bound::Included(bytes(&expr.high)?))
        }
        _ => return None,
    };
    Some(Span { low, high })
}

/// Whether `expr` is the column `name`.
fn is_column(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Column(column) if column.name == name)
}

/// How much of `filter` the source enforces: exactly the trie names, inexactly the key bounds and
/// the upper interval end.
fn pushdown(output: &Output, filter: &Expr) -> TableProviderFilterPushDown {
    if bounds(filter, "child_trie_key").is_some() {
        TableProviderFilterPushDown::Exact
    } else if bounds(filter, "key").is_some()
        || matches!(output, Output::Intervals(_)) && until(filter, Depth::ROOT).is_some()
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
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "predicates without an upper interval end stay with DataFusion"
)]
fn until(filter: &Expr, depth: Depth) -> Option<u32> {
    // A conjunction nested deeper than the budget leaves its bound to DataFusion.
    let below = depth.descend()?;
    let value = match filter {
        Expr::BinaryExpr(expr) if expr.op == Operator::And => {
            return match (until(&expr.left, below), until(&expr.right, below)) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (left, right) => left.or(right),
            };
        }
        Expr::BinaryExpr(expr) => {
            let (column, op, value) = comparison(expr)?;
            if column.name != "to_block" {
                return None;
            }
            let value = number(value)?;
            match op {
                Operator::Eq | Operator::LtEq => value,
                Operator::Lt => value.saturating_sub(1),
                _ => return None,
            }
        }
        Expr::Between(expr) if !expr.negated && is_column(&expr.expr, "to_block") => {
            number(&expr.high)?
        }
        _ => return None,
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
    fold: StateTable,
    projection: Option<Vec<usize>>,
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
        // claim(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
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
            pool: Arc::clone(context.memory_pool()),
            counters: Arc::new(Counters::new(&self.metrics, partition)),
        };
        let stream = table::stream(
            "state output",
            Arc::clone(&self.fold.schema),
            context,
            move |output, active| {
                Ok(batches::batches(execution, batch_size, Arc::clone(output), active))
            },
        );
        let Some(projection) = self.projection.clone() else {
            return Ok(make_cooperative(stream));
        };
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream.map(move |batch| projected(batch, &projection)),
        ))))
    }
}

/// `batch` with only the columns of `projection`.
fn projected(batch: Result<RecordBatch>, projection: &[usize]) -> Result<RecordBatch> {
    Ok(batch?.project(projection)?)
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

/// Output columns accumulated until a batch is full.
struct Columns {
    tries: BinaryBuilder,
    keys: BinaryBuilder,
    starts: Vec<u64>,
    stops: Vec<u64>,
    olds: BinaryBuilder,
    values: BinaryBuilder,
    bytes: usize,
}

struct Batches<'borrowed> {
    output: &'borrowed Output,
    schema: &'borrowed SchemaRef,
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
            bytes: 0,
        }))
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
        let value_bytes = match value {
            Some(value) => value.len(),
            None => 0,
        };
        let columns = self.admit(trie.len() + key.len() + value_bytes)?;
        columns.tries.append_value(trie);
        columns.keys.append_value(key);
        columns.starts.push(u64::from(from.max(first)));
        columns.stops.push(to);
        columns.values.append_option(value);
        #[expect(
            clippy::disallowed_methods,
            reason = "a deletion or absent value occupies no bytes"
        )]
        let size = key.len() + value.map_or(0, <[u8]>::len);
        columns.bytes += size;
        Ok(())
    }

    fn change(
        &mut self,
        trie: &[u8],
        key: &[u8],
        old: Option<&[u8]>,
        new: Option<&[u8]>,
    ) -> Result<()> {
        let old_bytes = match old {
            Some(value) => value.len(),
            None => 0,
        };
        let new_bytes = match new {
            Some(value) => value.len(),
            None => 0,
        };
        let columns = self.admit(trie.len() + key.len() + old_bytes + new_bytes)?;
        columns.tries.append_value(trie);
        columns.keys.append_value(key);
        columns.olds.append_option(old);
        columns.values.append_option(new);
        #[expect(
            clippy::disallowed_methods,
            reason = "a deletion or absent value occupies no bytes"
        )]
        let size = key.len() + old.map_or(0, <[u8]>::len) + new.map_or(0, <[u8]>::len);
        columns.bytes += size;
        Ok(())
    }

    fn remaining(&self) -> usize {
        match &self.open {
            Some(columns) => self.rows.saturating_sub(columns.keys.len()),
            None => self.rows,
        }
    }

    fn ready(&self) -> bool {
        self.open.as_ref().is_some_and(|columns| {
            columns.keys.len() >= self.rows || columns.bytes >= table::BATCH_BYTES
        })
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>> {
        let Some(mut columns) = self.open.take() else { return Ok(None) };
        let count = columns.keys.len();
        let arrays: Vec<ArrayRef> = match self.output {
            Output::Intervals(genesis) => vec![
                Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                    core::iter::repeat_n(Some(genesis.as_bytes()), count),
                    32,
                )?),
                Arc::new(columns.tries.finish()),
                Arc::new(columns.keys.finish()),
                Arc::new(UInt64Array::from(columns.starts)),
                Arc::new(UInt64Array::from(columns.stops)),
                Arc::new(columns.values.finish()),
            ],
            Output::Diff => vec![
                Arc::new(columns.tries.finish()),
                Arc::new(columns.keys.finish()),
                Arc::new(columns.olds.finish()),
                Arc::new(columns.values.finish()),
            ],
        };
        let batch = RecordBatch::try_new(Arc::clone(self.schema), arrays)?;
        self.memory.try_resize(batch.get_array_memory_size())?;
        Ok(Some(batch))
    }
}

#[cfg(test)]
mod tests;
