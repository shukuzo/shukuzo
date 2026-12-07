use crate::error::{SqlError, external};
use crate::relation::comparison;
use crate::session::Depth;
use crate::table;
use arrow::array::{
    ArrayBuilder as _, ArrayRef, BinaryArray, BinaryBuilder, FixedSizeBinaryBuilder, ListBuilder,
    RecordBatch, RecordBatchOptions, StringBuilder, TimestampMillisecondArray, UInt32Array,
    UInt32Builder,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::StorageBytes;

use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::{
    Expr, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_expr::analysis::{AnalysisContext, ExprBoundaries, analyze};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use scale_info::TypeDefPrimitive;

use core::num::NonZeroUsize;
use core::ops::{ControlFlow, RangeInclusive};
use either::Either;
use shukuzo_store::{code, import};
use sp_core::traits::CallContext;
use sp_core::{H256, U256};
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::Arc;

pub(crate) mod time;

#[cfg(test)]
mod tests;

/// A stored `blocks` column, in table order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BlocksColumn {
    Number,
    Hash,
    ParentHash,
    StateRoot,
    ExtrinsicsRoot,
    Header,
    Body,
    Timestamp,
    StoredCodeHash,
    StateCodeHash,
    ExecutionCodeHash,
    StateCodeSource,
    ExecutionCodeSource,
    Justification,
}

const _: () = assert!(
    size_of::<BlocksColumn>() == size_of::<u8>(),
    "a column is one byte, so the projected column lists stay small",
);

/// The width of a hash column, in bytes.
const HASH_WIDTH: i32 = 32;

/// The timestamp a run of blocks shares, absent where the run holds no state.
pub(crate) struct Timestamp {
    /// The blocks sharing this value.
    blocks: RangeInclusive<u32>,
    /// The declared timestamp, absent if the runtime declares no timestamp entry.
    value: Option<i64>,
}

/// The counters of a scan: header bytes scanned, header payloads read and header logical decodes.
const COUNTERS: usize = 3;

/// The buffer sizes of a batch: header, justification, body items and body bytes.
const BUFFERS: usize = 4;

/// The order in which a scan reads blocks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    Ascending,
    Descending,
}

/// How a timestamp's stored bytes are kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Payload {
    Plain,
    Hashed,
}

impl BlocksColumn {
    const ALL: [Self; 14] = [
        Self::Number,
        Self::Hash,
        Self::ParentHash,
        Self::StateRoot,
        Self::ExtrinsicsRoot,
        Self::Header,
        Self::Body,
        Self::Timestamp,
        Self::StoredCodeHash,
        Self::StateCodeHash,
        Self::ExecutionCodeHash,
        Self::StateCodeSource,
        Self::ExecutionCodeSource,
        Self::Justification,
    ];

    fn field(self) -> Field {
        match self {
            Self::Number => Field::new("number", DataType::UInt32, false),
            Self::Hash => hash_field("hash"),
            Self::ParentHash => hash_field("parent_hash"),
            Self::StateRoot => hash_field("state_root"),
            Self::ExtrinsicsRoot => hash_field("extrinsics_root"),
            Self::Header => Field::new("header", DataType::Binary, false),
            Self::Body => Field::new(
                "body",
                DataType::List(Arc::new(Field::new("item", DataType::Binary, false))),
                true,
            ),
            Self::Timestamp => Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
                true,
            ),
            Self::StoredCodeHash => nullable_hash_field("stored_code_hash"),
            Self::StateCodeHash => nullable_hash_field("state_code_hash"),
            Self::ExecutionCodeHash => nullable_hash_field("execution_code_hash"),
            Self::StateCodeSource => Field::new("state_code_source", DataType::Utf8, true),
            Self::ExecutionCodeSource => Field::new("execution_code_source", DataType::Utf8, true),
            Self::Justification => Field::new("justification", DataType::Binary, true),
        }
    }
}

fn hash_field(name: &str) -> Field {
    Field::new(name, DataType::FixedSizeBinary(HASH_WIDTH), false)
}

fn nullable_hash_field(name: &str) -> Field {
    hash_field(name).with_nullable(true)
}

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(Vec::from(BlocksColumn::ALL.map(BlocksColumn::field))))
}

pub(crate) fn table(
    preparation: &Arc<crate::preparation::Preparation>,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    shukuzo_store::availability::requested(&blocks, preparation.head())
        .map_err(external("blocks"))?;
    let source = BlocksTable {
        source: preparation.blocks().map_err(external("blocks"))?,
        range: blocks,
        state: Arc::clone(preparation.source()),
        execution: Some(Arc::clone(preparation.source())),
        columns: Vec::from(BlocksColumn::ALL),
        schema: fields(),
        reverse: false,
        limit: None,
    };
    let plan = LogicalPlanBuilder::scan("blocks", provider_as_source(Arc::new(source)), None)?;
    Ok(ViewTable::new(plan.build()?, None))
}

#[derive(Debug, Clone)]
pub(crate) struct BlocksTable {
    source: Arc<import::Blocks>,
    /// The captured blocks the pushed number filters select.
    range: RangeInclusive<u32>,
    state: Arc<code::Capture>,
    execution: Option<Arc<code::Capture>>,
    columns: Vec<BlocksColumn>,
    schema: SchemaRef,
    reverse: bool,
    limit: Option<usize>,
}

#[tonic::async_trait]
impl TableProvider for BlocksTable {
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
        let mut pushdown = Vec::with_capacity(filters.len());
        for filter in filters {
            pushdown.push(if exact_number_filter(filter, "number") {
                TableProviderFilterPushDown::Exact
            } else {
                TableProviderFilterPushDown::Unsupported
            });
        }
        Ok(pushdown)
    }

    async fn scan(
        &self,
        _state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let columns = match projection {
            Some(projection) => projection
                .iter()
                .map(|&index| {
                    *self.columns.get(index).expect(
                        "DataFusion projects by indices into this provider's schema, which lists `columns`",
                    )
                })
                .collect(),
            None => self.columns.clone(),
        };
        let schema =
            Arc::new(Schema::new(columns.iter().map(|column| column.field()).collect::<Vec<_>>()));
        let mut range = self.range.clone();
        for filter in filters {
            if let Some(selected) = exact_bounds(filter, "number", range.clone()) {
                range = selected;
            }
        }
        if range.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let order =
            columns.iter().position(|column| *column == BlocksColumn::Number).map(|index| {
                [PhysicalSortExpr::new(
                    Arc::new(Column::new("number", index)),
                    SortOptions { descending: self.reverse, nulls_first: false },
                )]
            });
        let properties = Arc::new(
            PlanProperties::new(
                EquivalenceProperties::new_with_orderings(Arc::clone(&schema), order),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Arc::new(Scan {
            source: Self {
                source: Arc::clone(&self.source),
                range,
                state: Arc::clone(&self.state),
                execution: self.execution.clone(),
                columns,
                schema,
                reverse: self.reverse,
                limit,
            },
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
            fetch: limit,
        }))
    }
}

#[derive(Debug, Clone)]
struct Scan {
    source: BlocksTable,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Blocks")
    }
}

impl ExecutionPlan for Scan {
    fn name(&self) -> &str {
        "Blocks"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }
    fn with_new_children(
        // plainstyle-allow(receiver-type): the DataFusion ExecutionPlan trait declares this method with an Arc<Self> receiver.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(String::from("Blocks has no inputs")));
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
    fn fetch(&self) -> Option<usize> {
        self.fetch
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        Some(Arc::new(Self {
            source: self.source.clone(),
            properties: Arc::clone(&self.properties),
            metrics: self.metrics.clone(),
            fetch: limit,
        }))
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        Ok(crate::order::pushdown(
            "number",
            crate::order::Reading {
                reverse: self.source.reverse,
                limited: self.fetch.is_some() || self.source.limit.is_some(),
            },
            order,
            |first| {
                let mut source = self.source.clone();
                source.reverse = first.options.descending;
                let properties = Arc::new(self.properties.as_ref().clone().with_eq_properties(
                    EquivalenceProperties::new_with_orderings(self.schema(), [[first.clone()]]),
                ));
                Arc::new(Self {
                    source,
                    properties,
                    metrics: self.metrics.clone(),
                    fetch: self.fetch,
                })
            },
        ))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(String::from("Blocks has one partition")));
        }
        let limit = match (self.source.limit, self.fetch) {
            (Some(producer), Some(fetch)) => Some(producer.min(fetch)),
            (Some(producer), None) => Some(producer),
            (None, fetch) => fetch,
        };
        let source = BlocksTable {
            source: Arc::clone(&self.source.source),
            range: self.source.range.clone(),
            state: Arc::clone(&self.source.state),
            execution: self.source.execution.clone(),
            columns: self.source.columns.clone(),
            schema: Arc::clone(&self.source.schema),
            reverse: self.source.reverse,
            limit,
        };
        Ok(make_cooperative(source.execute(context, Some(&self.metrics))))
    }
}

impl BlocksTable {
    fn execute(
        &self,
        context: Arc<TaskContext>,
        metrics: Option<&ExecutionPlanMetricsSet>,
    ) -> SendableRecordBatchStream {
        let counters = metrics.map(|metrics| {
            ["header_bytes_scanned", "header_payloads_read", "header_logical_decodes"]
                .map(|name| MetricBuilder::new(metrics).counter(name, 0))
        });
        let source = self.clone();
        let batch_size = context.session_config().batch_size();
        let pool = Arc::clone(context.memory_pool());
        let memory = Arc::new(MemoryConsumer::new("blocks producer").register(&pool));
        table::stream("block", Arc::clone(&self.schema), context, move |_output, active| {
            if source.columns == [BlocksColumn::Number] {
                return Ok(Either::Left(source.numbers(batch_size, memory, counters)?));
            }
            let reading = Arc::new(memory.new_empty());
            source
                .batches(batch_size, memory, reading, counters, Some(active))
                .map(Either::Right)
                .map_err(external("block"))
        })
    }

    fn headers(
        &self,
        budget: Arc<Budget>,
        counters: Option<[Count; COUNTERS]>,
    ) -> impl Iterator<Item = core::result::Result<Input, shukuzo_store::StoreError>> + use<> {
        let source = Arc::clone(&self.source);
        let reverse = self.reverse;
        let proof = if self.has(BlocksColumn::Justification) {
            import::HeaderProof::Held
        } else {
            import::HeaderProof::Omit
        };
        let mut remaining = Some(self.range.clone());
        core::iter::from_fn(move || {
            let mut range = remaining.take()?;
            let required = if reverse { range.next_back() } else { range.next() }?;
            let mut memory = match budget.charge(0) {
                Ok(memory) => memory,
                Err(error) => return Some(Err(shukuzo_store::StoreError::from(error))),
            };
            let mut reads = shukuzo_store::file::Reads::default();
            let metrics = counters.as_ref().map(|_| &mut reads);
            let row = source.header_at(required, proof, &mut memory, metrics);
            if let Some(counters) = &counters {
                // reason: both sides hold three values, so `zip` visits every counter.
                for (counter, amount) in counters.iter().zip([
                    reads.requested_bytes,
                    reads.unit_decodes,
                    reads.logical_decodes,
                ]) {
                    counter
                        .add(usize::try_from(amount).expect("a byte count fits the address space"));
                }
            }
            match row {
                Ok(row) if row.header.number == required => {
                    remaining = Some(range);
                    Some(Ok(Input { row, body: None, memory, body_memory: Charge::default() }))
                }
                Ok(_) => Some(Err(shukuzo_store::StoreError::MissingHeader { block: required })),
                Err(error) => Some(Err(error)),
            }
        })
    }

    fn has(&self, column: BlocksColumn) -> bool {
        self.columns.contains(&column)
    }

    const fn direction(&self) -> Direction {
        if self.reverse { Direction::Descending } else { Direction::Ascending }
    }

    fn numbers(
        self,
        batch_size: usize,
        memory: Arc<MemoryReservation>,
        counters: Option<[Count; COUNTERS]>,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>>> {
        let workspace = table::budget(Arc::new(memory.new_empty())).map_err(external("blocks"))?;
        let mut headers = self.headers(workspace, counters);
        let mut remaining = self.limit.unwrap_or(usize::MAX);
        Ok(core::iter::from_fn(move || {
            if remaining == 0 {
                return None;
            }
            (|| -> Result<Option<RecordBatch>> {
                let _ = memory.free();
                let size = batch_size.min(remaining);
                let Some(bytes) = size
                    .checked_mul(size_of::<u32>())
                    .and_then(|bytes| bytes.checked_add(size_of::<UInt32Array>()))
                else {
                    return Err(DataFusionError::ResourcesExhausted(String::from(
                        "block number buffer size overflow",
                    )));
                };
                memory.try_grow(bytes)?;
                let mut numbers = UInt32Builder::with_capacity(size);
                for row in headers.by_ref().take(size) {
                    let row = row.map_err(external("block"))?;
                    numbers.append_value(row.row.header.number);
                    drop(row);
                }
                if numbers.is_empty() {
                    return Ok(None);
                }
                remaining -= numbers.len();
                Ok(Some(RecordBatch::try_new(
                    Arc::clone(&self.schema),
                    vec![Arc::new(numbers.finish())],
                )?))
            })()
            .transpose()
        }))
    }

    fn batches(
        self,
        batch_size: usize,
        memory: Arc<MemoryReservation>,
        reading: Arc<MemoryReservation>,
        counters: Option<[Count; COUNTERS]>,
        active: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    ) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send + 'static, SqlError> {
        let blocks =
            u64::from(*self.range.end()).saturating_sub(u64::from(*self.range.start())) + 1;
        let blocks = usize::try_from(blocks).expect("a block count fits the address space");
        let batch_size = batch_size.min(blocks);
        let reading = table::budget(reading)?;
        let headers = self.headers(Arc::clone(&reading), counters);
        let state_needed =
            self.has(BlocksColumn::StateCodeHash) || self.has(BlocksColumn::StateCodeSource);
        let execution_needed = self.has(BlocksColumn::ExecutionCodeHash)
            || self.has(BlocksColumn::ExecutionCodeSource);
        let code = reading.charge(0).map_err(shukuzo_store::StoreError::from)?;
        let remaining = self.limit.unwrap_or(usize::MAX);
        let queue_capacity = if self.has(BlocksColumn::Body) {
            match self.limit {
                Some(limit) => batch_size.min(limit),
                None => batch_size,
            }
        } else {
            0
        };
        let header_queue_memory = memory.new_empty();
        let Some(queue_bytes) = queue_capacity.checked_mul(size_of::<Input>()) else {
            return Err(SqlError::SizeOverflow);
        };
        header_queue_memory
            .try_grow(queue_bytes)
            .map_err(|error| SqlError::Reserve(Box::new(error)))?;
        let body_memory = reading.charge(0).map_err(shukuzo_store::StoreError::from)?;
        let mut producer = Producer {
            context: Reader {
                table: self,
                memory,
                reading,
                active,
                batch_size,
                state_needed,
                execution_needed,
            },
            queue: Queue {
                headers,
                pending: None,
                waiting: VecDeque::with_capacity(queue_capacity),
                bodies: BTreeMap::new(),
                body_memory,
                covered: None,
                remaining,
            },
            state: Vec::new(),
            execution: Vec::new(),
            code,
        };
        Ok(core::iter::from_fn(move || {
            let _header_queue_guard = &header_queue_memory;
            producer.next_batch()
        }))
    }
}

pub(crate) fn physical_bounds(
    filter: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
    name: &str,
    blocks: RangeInclusive<u32>,
) -> Result<Option<RangeInclusive<u32>>> {
    let context = AnalysisContext::new(vec![ExprBoundaries {
        column: Column::new(name, 0),
        interval: Some(Interval::try_new(
            ScalarValue::UInt32(Some(*blocks.start())),
            ScalarValue::UInt32(Some(*blocks.end())),
        )?),
        distinct_count: Precision::Absent,
    }]);
    let context = analyze(filter, context, schema)?;
    let boundary = context.boundaries.first().expect("the analysis keeps its one column");
    let Some(interval) = &boundary.interval else { return Ok(None) };
    Ok(Some(match (interval.lower(), interval.upper()) {
        (ScalarValue::UInt32(Some(first)), ScalarValue::UInt32(Some(last))) => {
            (*blocks.start()).max(*first)..=(*blocks.end()).min(*last)
        }
        _ => blocks,
    }))
}

pub(crate) fn exact_number_filter(filter: &Expr, name: &str) -> bool {
    integer_bounds(filter, name, Depth::ROOT).is_some()
}

/// The exact integer selection, or none when the expression needs `DataFusion` evaluation.
pub(crate) fn exact_bounds(
    filter: &Expr,
    name: &str,
    blocks: RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let (first, last) = integer_bounds(filter, name, Depth::ROOT)?;
    let first = first.max(i128::from(*blocks.start()));
    let last = last.min(i128::from(*blocks.end()));
    if first > last {
        return Some(RangeInclusive::new(1, 0));
    }
    let first = u32::try_from(first).expect("the first bound is clamped to the block range");
    let last = u32::try_from(last).expect("the last bound is clamped to the block range");
    Some(first..=last)
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only exactly bounded predicates over the UInt32 block domain are enforced"
)]
fn integer_bounds(filter: &Expr, name: &str, depth: Depth) -> Option<(i128, i128)> {
    let below = depth.descend()?;
    let last = i128::from(u32::MAX);
    Some(match filter {
        Expr::BinaryExpr(expr) if expr.op == Operator::And => {
            let (left_low, left_high) = integer_bounds(&expr.left, name, below)?;
            let (right_low, right_high) = integer_bounds(&expr.right, name, below)?;
            (left_low.max(right_low), left_high.min(right_high))
        }
        Expr::BinaryExpr(expr) => {
            let (column, op, value) = comparison(expr)?;
            if column.name != name {
                return None;
            }
            let value = literal(value)?;
            match op {
                Operator::Eq => (value, value),
                Operator::Lt => (0, value - 1),
                Operator::LtEq => (0, value),
                Operator::Gt => (value + 1, last),
                Operator::GtEq => (value, last),
                _ => return None,
            }
        }
        Expr::Between(expr) if !expr.negated && is_number(&expr.expr, name) => {
            (literal(&expr.low)?, literal(&expr.high)?)
        }
        _ => return None,
    })
}

fn is_number(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Column(column) if column.name == name)
}

fn literal(expr: &Expr) -> Option<i128> {
    let Expr::Literal(ScalarValue::UInt32(Some(value)), _) = expr else { return None };
    Some(i128::from(*value))
}

struct Input {
    row: shukuzo_store::finality::Row,
    body: Option<Vec<Vec<u8>>>,
    memory: Charge,
    body_memory: Charge,
}

/// What a producer reads with, which none of its batches changes.
struct Reader {
    table: BlocksTable,
    memory: Arc<MemoryReservation>,
    reading: Arc<Budget>,
    active: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    batch_size: usize,
    state_needed: bool,
    execution_needed: bool,
}

impl Reader {
    fn has(&self, column: BlocksColumn) -> bool {
        self.table.columns.contains(&column)
    }

    fn continuing(&self) -> bool {
        self.active.as_ref().is_none_or(|active| active())
    }
}

/// The headers read ahead of the batch being gathered and the bodies fetched for them.
struct Queue<H> {
    headers: H,
    pending: Option<Input>,
    // plainstyle-allow(bulk-size): admission uses the compiler's actual layout of the store row and DataFusion reservations.
    waiting: VecDeque<Input>,
    bodies: BTreeMap<u32, Vec<Vec<u8>>>,
    body_memory: Charge,
    covered: Option<RangeInclusive<u32>>,
    remaining: usize,
}

impl<H: Iterator<Item = core::result::Result<Input, shukuzo_store::StoreError>>> Queue<H> {
    /// The inputs of the next batch with the bytes its four buffers hold, or none when the scan
    /// is over or cancelled.
    fn gather(&mut self, context: &Reader) -> Result<Option<(Vec<Input>, [usize; BUFFERS])>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let capacity = context.batch_size.min(self.remaining);
        let Some(slots) = capacity.checked_mul(size_of::<Input>()) else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "block input slots overflow",
            )));
        };
        context.memory.try_grow(slots)?;
        let mut rows = Vec::with_capacity(capacity);
        let mut bytes = [0_usize; BUFFERS];
        let mut admitted = 0_usize;
        while rows.len() < capacity && self.remaining != 0 {
            let step = self.next(context, rows.len(), capacity)?;
            let input = match step {
                ControlFlow::Continue(Some(input)) => input,
                ControlFlow::Continue(None) => break,
                ControlFlow::Break(()) => return Ok(None),
            };
            let total = added(bytes, &input, &context.table.columns)?;
            let Some(held) = admitted
                .checked_add(input.memory.bytes())
                .and_then(|so_far| so_far.checked_add(input.body_memory.bytes()))
            else {
                return Err(DataFusionError::ResourcesExhausted(String::from(
                    "block input bytes overflow",
                )));
            };
            let mut output = 0_usize;
            for value in total {
                let Some(sum) = output.checked_add(value) else {
                    return Err(DataFusionError::ResourcesExhausted(String::from(
                        "block output bytes overflow",
                    )));
                };
                output = sum;
            }
            if !rows.is_empty() && (held > table::BATCH_BYTES || output > table::BATCH_BYTES) {
                self.pending = Some(input);
                break;
            }
            admitted = held;
            bytes = total;
            rows.push(input);
            self.remaining -= 1;
            if admitted >= table::BATCH_BYTES || output >= table::BATCH_BYTES {
                break;
            }
        }
        if rows.is_empty() { Ok(None) } else { Ok(Some((rows, bytes))) }
    }

    /// The next input, nothing when the headers end or the batch must close first, or a break when
    /// the scan is cancelled.
    fn next(
        &mut self,
        context: &Reader,
        rows: usize,
        capacity: usize,
    ) -> Result<ControlFlow<(), Option<Input>>> {
        if let Some(input) = self.pending.take() {
            return Ok(ControlFlow::Continue(Some(input)));
        }
        if !context.has(BlocksColumn::Body) {
            let Some(input) = self.headers.next().transpose().map_err(external("block"))? else {
                return Ok(ControlFlow::Continue(None));
            };
            return Ok(ControlFlow::Continue(Some(input)));
        }
        if self.waiting.is_empty() {
            let wanted = capacity.saturating_sub(rows).min(self.remaining);
            if !self.refill(context, wanted)? {
                return Ok(ControlFlow::Break(()));
            }
        }
        let Some(first) = self.waiting.front() else { return Ok(ControlFlow::Continue(None)) };
        let fetched =
            self.covered.as_ref().is_some_and(|range| range.contains(&first.row.header.number));
        if !fetched {
            if rows != 0 {
                return Ok(ControlFlow::Continue(None));
            }
            self.load_bodies(context, capacity)?;
        }
        // reason: the queue's front was inspected above without removing it.
        let mut input = self.waiting.pop_front().expect("queue front was inspected above");
        let block = input.row.header.number;
        input.body = self.bodies.remove(&block);
        if block != 0 && input.body.is_none() {
            return Err(external("blocks")(shukuzo_store::StoreError::MissingBody { block }));
        }
        let bytes = match &input.body {
            Some(body) => {
                body.capacity() * size_of::<Vec<u8>>()
                    + body.iter().map(Vec::capacity).sum::<usize>()
            }
            None => 0,
        };
        input.body_memory = self.body_memory.split(bytes);
        Ok(ControlFlow::Continue(Some(input)))
    }

    /// Reads headers into the queue until it holds `wanted` or a batch's bytes, and says whether
    /// the scan is still active.
    fn refill(&mut self, context: &Reader, wanted: usize) -> Result<bool> {
        let mut held = 0_usize;
        while self.waiting.len() < wanted {
            if !context.continuing() {
                return Ok(false);
            }
            let Some(row) = self.headers.next() else { break };
            let input = row.map_err(external("block"))?;
            let Some(sum) = held.checked_add(input.memory.bytes()) else {
                return Err(DataFusionError::ResourcesExhausted(String::from(
                    "header queue overflow",
                )));
            };
            held = sum;
            self.waiting.push_back(input);
            if held >= table::BATCH_BYTES {
                break;
            }
        }
        Ok(true)
    }

    /// Fetches the bodies of the range the queued headers span.
    fn load_bodies(&mut self, context: &Reader, capacity: usize) -> Result<()> {
        self.bodies = BTreeMap::new();
        self.body_memory.shrink(self.body_memory.bytes());
        // reason: the queue is nonempty and its last row bounds this body's requested range.
        let first = self.waiting.front().expect("queue holds a header row");
        let last = self.waiting.back().expect("queue holds a header row");
        let from = first.row.header.number.min(last.row.header.number);
        let to = first.row.header.number.max(last.row.header.number);
        let Some(targets) = NonZeroUsize::new(capacity) else {
            return Err(DataFusionError::Configuration(String::from(
                "block batch must be positive",
            )));
        };
        // reason: BATCH_BYTES is the positive native batch target.
        let bytes = NonZeroUsize::new(table::BATCH_BYTES).expect("positive native batch target");
        let next = context
            .table
            .source
            .bodies_batch(
                from..=to,
                if context.table.reverse {
                    import::Direction::Reverse
                } else {
                    import::Direction::Forward
                },
                targets,
                bytes,
                &mut self.body_memory,
                Some(&|| context.continuing()),
            )
            .map_err(external("block"))?;
        // reason: the first and last queue rows construct a nonempty range.
        let (range, bodies) = next.expect("queue rows construct a range");
        self.bodies = bodies;
        self.covered = Some(range);
        Ok(())
    }
}

/// The four buffer sizes of a batch after it takes `input`: header, justification, body items and
/// body bytes.
fn added(
    mut total: [usize; BUFFERS],
    input: &Input,
    columns: &[BlocksColumn],
) -> Result<[usize; BUFFERS]> {
    let shukuzo_store::finality::Row { proof: justification, encoded, header: _ } = &input.row;
    let mut body_bytes = 0_usize;
    for item in input.body.as_ref().into_iter().flatten() {
        let Some(sum) = body_bytes.checked_add(item.len()) else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "block body bytes overflow",
            )));
        };
        body_bytes = sum;
    }
    let sizes = [
        if columns.contains(&BlocksColumn::Header) { encoded.len() } else { 0 },
        if columns.contains(&BlocksColumn::Justification) {
            match justification {
                Some(value) => value.len(),
                None => 0,
            }
        } else {
            0
        },
        match &input.body {
            Some(value) => value.len(),
            None => 0,
        },
        body_bytes,
    ];
    // reason: both arrays hold the four buffer sizes, so `zip` visits every one.
    for (slot, next) in total.iter_mut().zip(sizes) {
        if i32::try_from(next).is_err() {
            return Err(DataFusionError::from(arrow::error::ArrowError::OffsetOverflowError(next)));
        }
        let Some(sum) = slot.checked_add(next) else {
            return Err(DataFusionError::ResourcesExhausted(String::from(
                "block batch bytes overflow",
            )));
        };
        *slot = sum;
    }
    Ok(total)
}

/// The batches of a scan, with the runs of code its columns need.
struct Producer<H> {
    context: Reader,
    queue: Queue<H>,
    state: Vec<code::Run>,
    execution: Vec<code::Run>,
    code: Charge,
}

impl<H: Iterator<Item = core::result::Result<Input, shukuzo_store::StoreError>>> Producer<H> {
    fn next_batch(&mut self) -> Option<Result<RecordBatch>> {
        if !self.context.continuing() {
            return None;
        }
        let _ = self.context.memory.free();
        let (headers, bytes) = match self.queue.gather(&self.context) {
            Ok(Some(rows)) => rows,
            Ok(None) => return None,
            Err(error) => return Some(Err(error)),
        };
        let (Some(first), Some(last)) = (headers.first(), headers.last()) else { return None };
        let blocks = first.row.header.number.min(last.row.header.number)
            ..=first.row.header.number.max(last.row.header.number);
        match self.batch(&headers, &bytes, blocks) {
            Ok(batch) => Some(Ok(batch)),
            Err(error) => Some(Err(external("block")(error))),
        }
    }

    fn batch(
        &mut self,
        headers: &[Input],
        bytes: &[usize; BUFFERS],
        blocks: RangeInclusive<u32>,
    ) -> Result<RecordBatch, SqlError> {
        if self.context.state_needed {
            self.prepare_state(headers)?;
        }
        if self.context.execution_needed {
            self.prepare_execution(headers)?;
        }
        let mut timestamp_charge =
            self.context.reading.charge(0).map_err(shukuzo_store::StoreError::from)?;
        let timestamps = if self.context.has(BlocksColumn::Timestamp) {
            timestamps(
                &self.context.table.source,
                &self.context.table.state,
                blocks,
                &mut timestamp_charge,
            )?
        } else {
            Vec::new()
        };
        let Some(output_bytes) = output_size(&self.context.table.columns, headers.len(), bytes)
        else {
            return Err(SqlError::SizeOverflow);
        };
        self.context
            .memory
            .try_grow(output_bytes)
            .map_err(|error| SqlError::Reserve(Box::new(error)))?;
        let mut columns: Vec<ArrayRef> = Vec::new();
        for column in &self.context.table.columns {
            columns.push(self.column(*column, headers, bytes, &timestamps)?);
        }
        RecordBatch::try_new_with_options(
            Arc::clone(&self.context.table.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(headers.len())),
        )
        .map_err(SqlError::from)
    }

    fn prepare_state(&mut self, headers: &[Input]) -> Result<(), SqlError> {
        let direction = self.context.table.direction();
        let runs = self.context.table.state.sources().filter(|(range, _)| {
            beyond(&self.state, range, direction)
                && headers.iter().any(|input| range.contains(&input.row.header.number))
        });
        let runs = match direction {
            Direction::Descending => Either::Left(runs.rev()),
            Direction::Ascending => Either::Right(runs),
        };
        let runs = prepare_runs(runs, direction, CallContext::Offchain, &mut self.code)?;
        append_runs(&mut self.state, runs, direction, &mut self.code)
    }

    fn prepare_execution(&mut self, headers: &[Input]) -> Result<(), SqlError> {
        let Some(captured) = &self.context.table.execution else { return Ok(()) };
        let direction = self.context.table.direction();
        let runs = captured.sources().filter(|(range, _)| {
            beyond(&self.execution, range, direction)
                && headers.iter().any(|input| {
                    input
                        .row
                        .header
                        .number
                        .checked_sub(1)
                        .is_some_and(|parent| range.contains(&parent))
                })
        });
        let runs = match direction {
            Direction::Descending => Either::Left(runs.rev()),
            Direction::Ascending => Either::Right(runs),
        };
        let runs = prepare_runs(runs, direction, CallContext::Onchain, &mut self.code)?;
        append_runs(&mut self.execution, runs, direction, &mut self.code)
    }

    fn column(
        &self,
        column: BlocksColumn,
        rows: &[Input],
        bytes: &[usize; BUFFERS],
        timestamps: &[Timestamp],
    ) -> Result<ArrayRef, SqlError> {
        let array: ArrayRef = match column {
            BlocksColumn::Number => Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|input| &input.row).map(|row| row.header.number),
            )),
            // reason: the header's hash is the hash of the bytes the store kept, so it is not
            // encoded again.
            BlocksColumn::Hash => {
                hashes(rows, &|row| Some(H256(sp_core::hashing::blake2_256(&row.encoded))))?
            }
            BlocksColumn::ParentHash => hashes(rows, &|row| Some(row.header.parent_hash))?,
            BlocksColumn::StateRoot => hashes(rows, &|row| Some(row.header.state_root))?,
            BlocksColumn::ExtrinsicsRoot => hashes(rows, &|row| Some(row.header.extrinsics_root))?,
            BlocksColumn::Header => {
                let mut values = BinaryBuilder::with_capacity(rows.len(), bytes[0]);
                for input in rows {
                    values.append_value(&input.row.encoded);
                }
                Arc::new(values.finish())
            }
            BlocksColumn::Body => {
                let mut values = ListBuilder::with_capacity(
                    BinaryBuilder::with_capacity(bytes[2], bytes[3]),
                    rows.len(),
                )
                .with_field(Arc::new(Field::new("item", DataType::Binary, false)));
                for input in rows {
                    let body = input.body.as_ref();
                    for item in body.into_iter().flatten() {
                        values.values().append_value(item);
                    }
                    values.append(body.is_some());
                }
                Arc::new(values.finish())
            }
            BlocksColumn::Timestamp => Arc::new(
                TimestampMillisecondArray::from_iter(
                    rows.iter()
                        .map(|input| &input.row)
                        .map(|row| time_at(timestamps, row.header.number)),
                )
                .with_timezone("UTC"),
            ),
            BlocksColumn::StoredCodeHash => hashes(rows, &|row| {
                hash(Some(self.context.table.state.as_ref()), row.header.number)
            })?,
            BlocksColumn::StateCodeHash => code_hashes(rows, &self.state, Some)?,
            BlocksColumn::ExecutionCodeHash => code_hashes(rows, &self.execution, code::execution)?,
            BlocksColumn::StateCodeSource => sources(rows, &self.state, Some),
            BlocksColumn::ExecutionCodeSource => sources(rows, &self.execution, code::execution),
            BlocksColumn::Justification => Arc::new(BinaryArray::from_iter(
                rows.iter().map(|input| &input.row).map(|row| row.proof.as_deref()),
            )),
        };
        Ok(array)
    }
}

/// Whether `range` lies past the runs prepared so far, in the direction of the scan.
fn beyond(runs: &[code::Run], range: &RangeInclusive<u32>, direction: Direction) -> bool {
    match direction {
        Direction::Descending => {
            runs.first().is_none_or(|prepared| range.end() < prepared.states.start())
        }
        Direction::Ascending => {
            runs.last().is_none_or(|prepared| range.start() > prepared.states.end())
        }
    }
}

/// The bytes the arrays of a batch of `rows` rows hold, or none when they overflow.
fn output_size(columns: &[BlocksColumn], rows: usize, bytes: &[usize; BUFFERS]) -> Option<usize> {
    let mut size = size_of::<RecordBatch>() + columns.len() * size_of::<ArrayRef>();
    for column in columns {
        let payload = match column {
            BlocksColumn::Number => rows.checked_mul(4),
            BlocksColumn::Header => bytes[0].checked_add((rows + 1) * 4),
            BlocksColumn::Justification => bytes[1].checked_add((rows + 1) * 4),
            BlocksColumn::Body => bytes[3].checked_add((bytes[2] + rows + 2) * 4),
            BlocksColumn::Timestamp => rows.checked_mul(8),
            BlocksColumn::StateCodeSource | BlocksColumn::ExecutionCodeSource => {
                rows.checked_mul(14).and_then(|sum| sum.checked_add(4))
            }
            BlocksColumn::Hash
            | BlocksColumn::ParentHash
            | BlocksColumn::StateRoot
            | BlocksColumn::ExtrinsicsRoot
            | BlocksColumn::StoredCodeHash
            | BlocksColumn::StateCodeHash
            | BlocksColumn::ExecutionCodeHash => rows.checked_mul(32),
        }?;
        // The list and its binary child reserve their offsets up front. The body payload
        // is copied once into the preallocated child buffer while the input is still owned.
        let workspace = if *column == BlocksColumn::Body { payload - bytes[3] } else { payload };
        size = size.checked_add(payload.checked_add(workspace)?.checked_add(256)?)?;
    }
    Some(size)
}

fn hashes(
    rows: &[Input],
    hash: &dyn Fn(&shukuzo_store::finality::Row) -> Option<H256>,
) -> Result<ArrayRef, SqlError> {
    let mut values = FixedSizeBinaryBuilder::with_capacity(rows.len(), HASH_WIDTH);
    for row in rows.iter().map(|input| &input.row) {
        match hash(row) {
            Some(hash) => values.append_value(hash.as_bytes())?,
            None => values.append_null(),
        }
    }
    Ok(Arc::new(values.finish()))
}

fn sources(rows: &[Input], runs: &[code::Run], block: fn(u32) -> Option<u32>) -> ArrayRef {
    let mut values = StringBuilder::with_capacity(rows.len(), rows.len() * 10);
    for header in rows.iter().map(|input| &input.row.header) {
        values.append_option(selected(runs, block(header.number)).map(source_name));
    }
    Arc::new(values.finish())
}

fn source_name(selected: &code::Selection) -> &'static str {
    if selected.substitute().is_some() {
        "substitute"
    } else if selected.is_override() {
        "override"
    } else {
        "stored"
    }
}

fn code_hashes(
    rows: &[Input],
    runs: &[code::Run],
    block: fn(u32) -> Option<u32>,
) -> Result<ArrayRef, SqlError> {
    hashes(rows, &|row| {
        selected(runs, block(row.header.number)).map(|selected| H256::from(selected.code().hash()))
    })
}

fn prepare_runs<'source>(
    sources: impl Iterator<Item = (RangeInclusive<u32>, Option<&'source code::Source>)>,
    direction: Direction,
    context: CallContext,
    charge: &mut Charge,
) -> Result<Vec<code::Run>, shukuzo_store::StoreError> {
    if direction == Direction::Ascending {
        return code::prepare(sources, context, charge);
    }
    let mut selected = Vec::new();
    for source in sources {
        charge.reserve(&mut selected, 1)?;
        selected.push(source);
    }
    selected.reverse();
    let bytes = selected.capacity() * size_of::<(RangeInclusive<u32>, Option<&code::Source>)>();
    let runs = code::prepare(selected, context, charge)?;
    charge.shrink(bytes);
    Ok(runs)
}

fn append_runs(
    kept: &mut Vec<code::Run>,
    runs: Vec<code::Run>,
    direction: Direction,
    charge: &mut Charge,
) -> Result<(), SqlError> {
    let Some(capacity) = kept.len().checked_add(runs.len()) else {
        return Err(SqlError::CountOverflow);
    };
    if capacity > kept.capacity() {
        charge
            .grow((capacity - kept.capacity()) * size_of::<code::Run>())
            .map_err(shukuzo_store::StoreError::from)?;
        let Ok(()) = kept.try_reserve_exact(runs.len()) else { return Err(SqlError::OutOfMemory) };
    }
    let released = runs.capacity() * size_of::<code::Run>();
    let count = runs.len();
    kept.extend(runs);
    if direction == Direction::Descending {
        #[expect(
            clippy::disallowed_methods,
            reason = "the extend above added count runs, so count is at most kept.len()"
        )]
        kept.rotate_right(count);
    }
    charge.shrink(released);
    Ok(())
}

/// A declaration and the post-states written under it.
struct TimestampInput {
    blocks: RangeInclusive<u32>,
    declaration: Option<([u8; size_of::<H256>()], TypeDefPrimitive)>,
}

fn timestamp_inputs(
    codes: &code::Capture,
    blocks: RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<impl Iterator<Item = Result<TimestampInput, SqlError>>, SqlError> {
    let blocks = (*blocks.start()).max(1)..=*blocks.end();
    let runs = if blocks.is_empty() {
        Vec::new()
    } else {
        let parents = code::parents(&blocks);
        code::prepare(
            codes.sources().filter_map(|(range, source)| {
                crate::preparation::overlap(range, &parents).map(|range| (range, source))
            }),
            CallContext::Onchain,
            charge,
        )?
    };
    Ok(runs.into_iter().map(timestamp_input))
}

fn timestamp_input(run: code::Run) -> Result<TimestampInput, SqlError> {
    // reason: `code::parents` excludes the state at the last possible block number.
    let first = *run.states.start() + 1;
    let last = *run.states.end() + 1;
    let selected = run.selection.ok_or(shukuzo_store::StoreError::MissingCode { block: first })?;
    let declaration = selected
        .code()
        .metadata()
        .and_then(|metadata| metadata.block_time())
        .map_err(|error| SqlError::TimestampSource { block: first, error: Box::new(error) })?;
    Ok(TimestampInput { blocks: first..=last, declaration })
}

/// Checks required timestamp state before optimizing the statement or reading values.
pub(crate) fn require_timestamps(
    source: &import::Blocks,
    codes: &code::Capture,
    blocks: RangeInclusive<u32>,
) -> Result<(), SqlError> {
    let mut working = codes.charge()?;
    for input in timestamp_inputs(codes, blocks, &mut working)? {
        let TimestampInput { blocks: post_states, declaration } = input?;
        if declaration.is_some() {
            source.require_timestamp_states(&post_states)?;
        }
    }
    Ok(())
}

/// Reads the timestamps under the declarations that executed the selected blocks.
pub(crate) fn timestamps(
    source: &import::Blocks,
    codes: &code::Capture,
    blocks: RangeInclusive<u32>,
    charge: &mut Charge,
) -> Result<Vec<Timestamp>, SqlError> {
    let mut working = charge.split(0);
    let inputs = timestamp_inputs(codes, blocks, &mut working)?;
    let mut timestamps = Vec::new();
    for input in inputs {
        let TimestampInput { blocks: post_states, declaration } = input?;
        let Some((key, primitive)) = declaration else {
            charge.reserve(&mut timestamps, 1).map_err(shukuzo_store::StoreError::from)?;
            timestamps.push(Timestamp { blocks: post_states, value: None });
            continue;
        };
        let mut payload = charge.split(0);
        for (span, bytes) in source.timestamps_for_key(&key, post_states, &mut payload)? {
            let block = *span.start();
            let bytes = bytes.ok_or(shukuzo_store::StoreError::MissingHistory { block })?;
            let value = selected_timestamp(&primitive, &bytes, block)?;
            charge.reserve(&mut timestamps, 1).map_err(shukuzo_store::StoreError::from)?;
            timestamps.push(Timestamp { blocks: span, value: Some(value) });
        }
    }
    Ok(timestamps)
}

fn time_at(runs: &[Timestamp], block: u32) -> Option<i64> {
    runs.get(runs.partition_point(|run| *run.blocks.end() < block))
        .filter(|run| run.blocks.contains(&block))
        .and_then(|run| run.value)
}

/// The timestamp of a selected run, from its hashed flag and bytes.
fn selected_timestamp(
    primitive: &TypeDefPrimitive,
    raw: &StorageBytes<Vec<u8>>,
    block: u32,
) -> Result<i64, SqlError> {
    let StorageBytes { hashed, bytes: value } = raw;
    let payload = if *hashed { Payload::Hashed } else { Payload::Plain };
    timestamp(primitive, payload, value, block)
}

fn timestamp(
    primitive: &TypeDefPrimitive,
    payload: Payload,
    mut input: &[u8],
    block: u32,
) -> Result<i64, SqlError> {
    if payload == Payload::Hashed {
        return Err(invalid(block));
    }
    let value = {
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match primitive {
            TypeDefPrimitive::U8 => Some(i64::from(decode_time::<u8>(&mut input, block)?)),
            TypeDefPrimitive::U16 => Some(i64::from(decode_time::<u16>(&mut input, block)?)),
            TypeDefPrimitive::U32 => Some(i64::from(decode_time::<u32>(&mut input, block)?)),
            TypeDefPrimitive::U64 => {
                let Ok(value) = i64::try_from(decode_time::<u64>(&mut input, block)?) else {
                    return Err(invalid(block));
                };
                Some(value)
            }
            TypeDefPrimitive::U128 => {
                let Ok(value) = i64::try_from(decode_time::<u128>(&mut input, block)?) else {
                    return Err(invalid(block));
                };
                Some(value)
            }
            TypeDefPrimitive::I8 => Some(i64::from(decode_time::<i8>(&mut input, block)?)),
            TypeDefPrimitive::I16 => Some(i64::from(decode_time::<i16>(&mut input, block)?)),
            TypeDefPrimitive::I32 => Some(i64::from(decode_time::<i32>(&mut input, block)?)),
            TypeDefPrimitive::I64 => Some(decode_time::<i64>(&mut input, block)?),
            TypeDefPrimitive::I128 => {
                let Ok(value) = i64::try_from(decode_time::<i128>(&mut input, block)?) else {
                    return Err(invalid(block));
                };
                Some(value)
            }
            TypeDefPrimitive::U256 | TypeDefPrimitive::I256 => {
                let value = decode_time::<U256>(&mut input, block)?;
                if value <= U256::from(i64::MAX) {
                    Some(value.low_u64().cast_signed())
                } else {
                    None
                }
            }
            _ => return Err(invalid(block)),
        }
    }
    .filter(|value| *value >= 0);
    let Some(value) = value else { return Err(invalid(block)) };
    if !input.is_empty() {
        return Err(invalid(block));
    }
    Ok(value)
}

fn decode_time<T: parity_scale_codec::Decode>(
    input: &mut &[u8],
    block: u32,
) -> Result<T, SqlError> {
    T::decode(input).map_err(|error| SqlError::MalformedTimestamp { block, error })
}

const fn invalid(block: u32) -> SqlError {
    SqlError::InvalidTimestamp { block }
}

fn selected(runs: &[code::Run], block: Option<u32>) -> Option<&code::Selection> {
    let number = block?;
    runs.get(runs.partition_point(|run| *run.states.end() < number))
        .and_then(|run| run.selection.as_ref())
}

fn hash(capture: Option<&code::Capture>, block: u32) -> Option<H256> {
    capture?.hashes().find(|(range, _)| range.contains(&block)).and_then(|(_, hash)| hash)
}
