use crate::error::{SqlError, external};
use crate::preparation::overlap;
use crate::relation::{self, Exact, Span};
use crate::session::Depth;
use crate::session::control::StatementControl;
use crate::table;
use arrow::array::{
    ArrayRef, BinaryArray, BinaryBuilder, FixedSizeBinaryBuilder, ListBuilder, RecordBatch,
    RecordBatchOptions, StringBuilder, TimestampMillisecondArray, UInt32Array,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::StorageBytes;

use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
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
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use scale_info::TypeDefPrimitive;

use core::num::NonZeroUsize;
use core::ops::{Bound, ControlFlow, RangeInclusive};
use either::Either;
use parking_lot::Mutex;
use shukuzo_store::{BlockTimeOrder, code, import};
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

/// A column that follows from a block's number, so a scan of such columns reads no header.
#[derive(Clone, Copy)]
enum Numbered {
    Number,
    Timestamp,
}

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
    control: &Arc<StatementControl>,
) -> Result<ViewTable> {
    shukuzo_store::availability::requested(&blocks, preparation.head())
        .map_err(external("blocks"))?;
    let source = preparation.blocks().map_err(external("blocks"))?;
    source.require_headers(&blocks).map_err(external("blocks"))?;
    let order = preparation.block_time_order().map_err(external("blocks"))?;
    let source = BlocksTable {
        order: Arc::new(Mutex::new(order)),
        control: Arc::clone(control),
        source,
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
    /// The statement's reading of the store's block-time order, extended in memory through the
    /// blocks a time bound needs.
    order: Arc<Mutex<BlockTimeOrder>>,
    control: Arc<StatementControl>,
    source: Arc<import::Blocks>,
    /// The captured blocks the pushed number and timestamp filters select, each with a header.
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
            let exact = match relation::span(filter, "number", literal, Depth::ROOT) {
                Some((_, exact)) => Some(exact),
                // A time bound is the number bound `scan` makes of it once the order is checked.
                None => match relation::span(filter, "timestamp", millis, Depth::ROOT) {
                    Some((_, exact))
                        if time::covered(
                            &self.order,
                            &self.source,
                            &self.state,
                            *self.range.end(),
                            &self.control,
                        )? =>
                    {
                        Some(exact)
                    }
                    Some(_) => Some(Exact::Hull),
                    None => None,
                },
            };
            pushdown.push(match exact {
                Some(Exact::Yes) => TableProviderFilterPushDown::Exact,
                Some(Exact::Hull) => TableProviderFilterPushDown::Inexact,
                None => TableProviderFilterPushDown::Unsupported,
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
            if let Some(selected) = narrowed_bounds(filter, "number", range.clone()) {
                range = selected;
            }
        }
        range = self.timed(filters, range)?;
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
                order: Arc::clone(&self.order),
                control: Arc::clone(&self.control),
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

impl Scan {
    /// The rows to emit at most: the lower of the pushed limit and the fetch.
    fn limit(&self) -> Option<usize> {
        match (self.source.limit, self.fetch) {
            (Some(producer), Some(fetch)) => Some(producer.min(fetch)),
            (Some(producer), None) => Some(producer),
            (None, fetch) => fetch,
        }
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
    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        // A minimum or maximum given here would make DataFusion answer the aggregate with a
        // literal that cannot be null, where the statement's declared schema says it can.
        let rows = self.source.selected(self.limit()).as_ref().map(count).unwrap_or(0);
        Ok(Arc::new(Statistics {
            num_rows: Precision::Exact(rows),
            total_byte_size: Precision::Absent,
            column_statistics: self.source.columns.iter().copied().map(nulls).collect(),
        }))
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
        let source = BlocksTable {
            order: Arc::clone(&self.source.order),
            control: Arc::clone(&self.source.control),
            source: Arc::clone(&self.source.source),
            range: self.source.range.clone(),
            state: Arc::clone(&self.source.state),
            execution: self.source.execution.clone(),
            columns: self.source.columns.clone(),
            schema: Arc::clone(&self.source.schema),
            reverse: self.source.reverse,
            limit: self.limit(),
        };
        Ok(make_cooperative(source.execute(context, Some(&self.metrics))))
    }
}

impl BlocksTable {
    /// `range` cut to the blocks whose time each timestamp bound of `filters` admits.
    fn timed(
        &self,
        filters: &[Expr],
        mut range: RangeInclusive<u32>,
    ) -> Result<RangeInclusive<u32>> {
        for filter in filters {
            if let Some((times, _)) = relation::span(filter, "timestamp", millis, Depth::ROOT)
                && !range.is_empty()
            {
                range = time::narrowed(
                    &self.order,
                    &self.source,
                    &self.state,
                    range,
                    &times,
                    &self.control,
                )?;
            }
        }
        Ok(range)
    }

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
            let reading = Arc::new(memory.new_empty());
            if let Some(columns) = source.numbered() {
                let reading = table::budget(reading).map_err(external("block"))?;
                return Ok(Either::Left(source.numbers(columns, batch_size, memory, reading)));
            }
            source
                .batches(batch_size, memory, reading, counters, Some(active))
                .map(Either::Right)
                .map_err(external("block"))
        })
    }

    /// The selected headers in reading order, read a batch at a time: at most `batch_size`
    /// headers, ending once their bytes reach a batch's. Each input holds its row's bytes
    /// uncharged until its batch is charged.
    fn headers(
        &self,
        batch_size: usize,
        counters: Option<[Count; COUNTERS]>,
    ) -> impl Iterator<Item = core::result::Result<Input, shukuzo_store::StoreError>> + use<> {
        let source = Arc::clone(&self.source);
        let direction =
            if self.reverse { import::Direction::Reverse } else { import::Direction::Forward };
        let proof = if self.has(BlocksColumn::Justification) {
            import::HeaderProof::Held
        } else {
            import::HeaderProof::Omit
        };
        let chunk = Chunk { direction, proof, batch_size, counters };
        let mut remaining = self.selected(self.limit);
        let mut read = VecDeque::new();
        core::iter::from_fn(move || {
            if read.is_empty() {
                remaining = chunk.read(&source, remaining.take()?, &mut read);
            }
            read.pop_front()
        })
    }

    fn has(&self, column: BlocksColumn) -> bool {
        self.columns.contains(&column)
    }

    const fn direction(&self) -> Direction {
        if self.reverse { Direction::Descending } else { Direction::Ascending }
    }

    /// The numbers the scan emits: the range cut to `limit` in reading order; none at limit 0.
    fn selected(&self, limit: Option<usize>) -> Option<RangeInclusive<u32>> {
        let (start, end) = (*self.range.start(), *self.range.end());
        if start > end || limit == Some(0) {
            return None;
        }
        // reason: the range holds a block and the limit is at least 1.
        let span = limit
            .and_then(|limit| u32::try_from(limit - 1).ok())
            .map(|span| span.min(end - start))
            .unwrap_or(end - start);
        Some(if self.reverse { end - span..=end } else { start..=start + span })
    }

    /// The projection where every column follows from the number, or none where one needs a
    /// header.
    fn numbered(&self) -> Option<Vec<Numbered>> {
        self.columns
            .iter()
            .map(|column| match column {
                BlocksColumn::Number => Some(Numbered::Number),
                BlocksColumn::Timestamp => Some(Numbered::Timestamp),
                BlocksColumn::Hash
                | BlocksColumn::ParentHash
                | BlocksColumn::StateRoot
                | BlocksColumn::ExtrinsicsRoot
                | BlocksColumn::Header
                | BlocksColumn::Body
                | BlocksColumn::StoredCodeHash
                | BlocksColumn::StateCodeHash
                | BlocksColumn::ExecutionCodeHash
                | BlocksColumn::StateCodeSource
                | BlocksColumn::ExecutionCodeSource
                | BlocksColumn::Justification => None,
            })
            .collect()
    }

    /// The selected numbers in batches. Every one has a held header, so none is read.
    fn numbers(
        self,
        columns: Vec<Numbered>,
        batch_size: usize,
        memory: Arc<MemoryReservation>,
        reading: Arc<Budget>,
    ) -> impl Iterator<Item = Result<RecordBatch>> + Send + 'static {
        // reason: DataFusion's batch size is not zero.
        let step = u32::try_from(batch_size - 1).unwrap_or(u32::MAX);
        let mut remaining = self.selected(self.limit);
        core::iter::from_fn(move || {
            let (start, end) = remaining.take()?.into_inner();
            // reason: `span` is at most the distance between the ends.
            let span = step.min(end - start);
            let batch = if self.reverse {
                let first = end - span;
                if start < first {
                    remaining = Some(start..=first - 1);
                }
                first..=end
            } else {
                let last = start + span;
                if last < end {
                    remaining = Some(last + 1..=end);
                }
                start..=last
            };
            Some(self.number_batch(&columns, &batch, &memory, &reading))
        })
    }

    fn number_batch(
        &self,
        columns: &[Numbered],
        numbers: &RangeInclusive<u32>,
        memory: &MemoryReservation,
        reading: &Arc<Budget>,
    ) -> Result<RecordBatch> {
        let rows = count(numbers);
        let _ = memory.free();
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
        for column in columns {
            // reason: the numbers fill one exact buffer, and collecting the times rounds theirs.
            let (values, array) = match column {
                Numbered::Number => (BlocksColumn::Number, size_of::<UInt32Array>()),
                Numbered::Timestamp => {
                    (BlocksColumn::Timestamp, ROUNDING + size_of::<TimestampMillisecondArray>())
                }
            };
            let Some(bytes) =
                payload(values, rows, &[0; BUFFERS]).and_then(|bytes| bytes.checked_add(array))
            else {
                return Err(DataFusionError::ResourcesExhausted(String::from(
                    "block batch bytes overflow",
                )));
            };
            memory.try_grow(bytes)?;
            arrays.push(match column {
                Numbered::Number => Arc::new(if self.reverse {
                    UInt32Array::from_iter_values(numbers.clone().rev())
                } else {
                    UInt32Array::from_iter_values(numbers.clone())
                }),
                Numbered::Timestamp => {
                    let mut charge = reading
                        .charge(0)
                        .map_err(shukuzo_store::StoreError::from)
                        .map_err(external("block"))?;
                    let runs = timestamps(&self.source, &self.state, numbers.clone(), &mut charge)
                        .map_err(external("block"))?;
                    let times: TimestampMillisecondArray = if self.reverse {
                        numbers.clone().rev().map(|block| time_at(&runs, block)).collect()
                    } else {
                        numbers.clone().map(|block| time_at(&runs, block)).collect()
                    };
                    Arc::new(times.with_timezone("UTC"))
                }
            });
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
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
        let headers = self.headers(batch_size, counters);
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
    exact_bounds(filter, name, 0..=u32::MAX).is_some()
}

/// The exact integer selection, or none when the expression needs `DataFusion` evaluation.
pub(crate) fn exact_bounds(
    filter: &Expr,
    name: &str,
    blocks: RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let (span, Exact::Yes) = relation::span(filter, name, literal, Depth::ROOT)? else {
        return None;
    };
    Some(clamp(&span, blocks))
}

/// The integer range covering every block `filter` can admit, including inexact hulls.
pub(crate) fn narrowed_bounds(
    filter: &Expr,
    name: &str,
    blocks: RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let (span, _) = relation::span(filter, name, literal, Depth::ROOT)?;
    Some(clamp(&span, blocks))
}

fn clamp(span: &Span<u32>, blocks: RangeInclusive<u32>) -> RangeInclusive<u32> {
    let first = match span.low {
        Bound::Unbounded => 0_i128,
        Bound::Included(value) => i128::from(value),
        Bound::Excluded(value) => i128::from(value) + 1,
    };
    let last = match span.high {
        Bound::Unbounded => i128::from(u32::MAX),
        Bound::Included(value) => i128::from(value),
        Bound::Excluded(value) => i128::from(value) - 1,
    };
    let first = first.max(i128::from(*blocks.start()));
    let last = last.min(i128::from(*blocks.end()));
    if first > last {
        return RangeInclusive::new(1, 0);
    }
    let first = u32::try_from(first).expect("the first bound is clamped to the block range");
    let last = u32::try_from(last).expect("the last bound is clamped to the block range");
    first..=last
}

/// The count of numbers in a range that holds one.
fn count(numbers: &RangeInclusive<u32>) -> usize {
    // reason: the range is not empty.
    usize::try_from(numbers.end() - numbers.start()).expect("a block count fits the address space")
        + 1
}

/// What is known of `column` without reading it: a block always has its number.
fn nulls(column: BlocksColumn) -> ColumnStatistics {
    let statistics = ColumnStatistics::new_unknown();
    if column == BlocksColumn::Number {
        statistics.with_null_count(Precision::Exact(0))
    } else {
        statistics
    }
}

fn literal(expr: &Expr) -> Option<u32> {
    let Expr::Literal(ScalarValue::UInt32(Some(value)), _) = expr else { return None };
    Some(*value)
}

fn millis(expr: &Expr) -> Option<i64> {
    let Expr::Literal(ScalarValue::TimestampMillisecond(Some(value), _), _) = expr else {
        return None;
    };
    Some(*value)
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
    state: Vec<code::Identified>,
    execution: Vec<code::Identified>,
    code: Charge,
}

/// How a header scan reads its chunks.
struct Chunk {
    direction: import::Direction,
    proof: import::HeaderProof,
    batch_size: usize,
    counters: Option<[Count; COUNTERS]>,
}

impl Chunk {
    /// Reads the next headers of `range` into `read` in reading order: at most `batch_size`, ending
    /// once their bytes reach a batch's, at a gap or at an error, which ends the scan. Returns the
    /// part of `range` left to read.
    fn read(
        &self,
        source: &import::Blocks,
        mut range: RangeInclusive<u32>,
        read: &mut VecDeque<core::result::Result<Input, shukuzo_store::StoreError>>,
    ) -> Option<RangeInclusive<u32>> {
        let reverse = self.direction == import::Direction::Reverse;
        let mut reads = shukuzo_store::file::Reads::default();
        let metrics = self.counters.as_ref().map(|_| &mut reads);
        let mut steps = source.headers(range.clone(), self.direction, self.proof, metrics);
        let mut bytes = 0;
        while read.len() < self.batch_size && bytes < table::BATCH_BYTES {
            let Some(required) = (if reverse { range.next_back() } else { range.next() }) else {
                break;
            };
            let input = match steps.next() {
                Some(Ok((row, memory))) if row.header.number == required => {
                    bytes += memory.bytes();
                    Ok(Input { row, body: None, memory, body_memory: Charge::default() })
                }
                Some(Ok(_)) | None => {
                    Err(shukuzo_store::StoreError::MissingHeader { block: required })
                }
                Some(Err(error)) => Err(error),
            };
            let ended = input.is_err();
            read.push_back(input);
            if ended {
                break;
            }
        }
        drop(steps);
        if let Some(counters) = &self.counters {
            // reason: both sides hold three values, so `zip` visits every counter.
            for (counter, amount) in counters.iter().zip([
                reads.requested_bytes,
                reads.unit_decodes,
                reads.logical_decodes,
            ]) {
                counter.add(usize::try_from(amount).expect("a byte count fits the address space"));
            }
        }
        if read.back().is_some_and(Result::is_ok) && !range.is_empty() { Some(range) } else { None }
    }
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
        let held = headers.iter().map(|input| input.memory.bytes()).sum();
        let _held_guard = match self.context.reading.charge(held) {
            Ok(charge) => charge,
            Err(error) => {
                return Some(Err(external("block")(shukuzo_store::StoreError::from(error))));
            }
        };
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
            self.prepare_state(&blocks)?;
        }
        if self.context.execution_needed {
            self.prepare_execution(&blocks)?;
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

    fn prepare_state(&mut self, blocks: &RangeInclusive<u32>) -> Result<(), SqlError> {
        let direction = self.context.table.direction();
        let runs = self.context.table.state.sources().filter(|(range, _)| {
            beyond(&self.state, range, direction) && overlap(range.clone(), blocks).is_some()
        });
        let runs = match direction {
            Direction::Descending => Either::Left(runs.rev()),
            Direction::Ascending => Either::Right(runs),
        };
        let runs = identify(runs, direction, &mut self.code)?;
        append_runs(&mut self.state, runs, direction, &mut self.code)
    }

    fn prepare_execution(&mut self, blocks: &RangeInclusive<u32>) -> Result<(), SqlError> {
        let Some(captured) = &self.context.table.execution else { return Ok(()) };
        // reason: genesis executes nothing.
        if *blocks.end() == 0 {
            return Ok(());
        }
        let direction = self.context.table.direction();
        let parents = code::parents(blocks);
        let runs = captured.sources().filter(|(range, _)| {
            beyond(&self.execution, range, direction) && overlap(range.clone(), &parents).is_some()
        });
        let runs = match direction {
            Direction::Descending => Either::Left(runs.rev()),
            Direction::Ascending => Either::Right(runs),
        };
        let runs = identify(runs, direction, &mut self.code)?;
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
fn beyond(runs: &[code::Identified], range: &RangeInclusive<u32>, direction: Direction) -> bool {
    match direction {
        Direction::Descending => {
            runs.first().is_none_or(|prepared| range.end() < prepared.states.start())
        }
        Direction::Ascending => {
            runs.last().is_none_or(|prepared| range.start() > prepared.states.end())
        }
    }
}

/// The bytes by which a column's buffers can exceed what they hold: their rounding.
const ROUNDING: usize = 256;

/// The bytes `rows` rows of `column` hold in its buffers, or none when they overflow.
fn payload(column: BlocksColumn, rows: usize, bytes: &[usize; BUFFERS]) -> Option<usize> {
    match column {
        BlocksColumn::Number => rows.checked_mul(4),
        BlocksColumn::Header => bytes[0].checked_add((rows + 1) * 4),
        BlocksColumn::Justification => bytes[1].checked_add((rows + 1) * 4),
        BlocksColumn::Body => bytes[3].checked_add((bytes[2] + rows + 2) * 4),
        // The validity bits follow the values.
        BlocksColumn::Timestamp => {
            rows.checked_mul(8).and_then(|sum| sum.checked_add(rows.div_ceil(8)))
        }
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
    }
}

/// The bytes the arrays of a batch of `rows` rows hold with the builders that fill them, or
/// none when they overflow.
fn output_size(columns: &[BlocksColumn], rows: usize, bytes: &[usize; BUFFERS]) -> Option<usize> {
    let mut size = size_of::<RecordBatch>() + columns.len() * size_of::<ArrayRef>();
    for column in columns {
        let held = payload(*column, rows, bytes)?;
        // The list and its binary child reserve their offsets up front. The body payload
        // is copied once into the preallocated child buffer while the input is still owned.
        let workspace = if *column == BlocksColumn::Body { held - bytes[3] } else { held };
        size = size.checked_add(held.checked_add(workspace)?.checked_add(ROUNDING)?)?;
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

fn sources(rows: &[Input], runs: &[code::Identified], block: fn(u32) -> Option<u32>) -> ArrayRef {
    let mut values = StringBuilder::with_capacity(rows.len(), rows.len() * 10);
    for header in rows.iter().map(|input| &input.row.header) {
        values.append_option(
            selected(runs, block(header.number))
                .map(|code| if code.substitute.is_some() { "substitute" } else { "stored" }),
        );
    }
    Arc::new(values.finish())
}

fn code_hashes(
    rows: &[Input],
    runs: &[code::Identified],
    block: fn(u32) -> Option<u32>,
) -> Result<ArrayRef, SqlError> {
    hashes(rows, &|row| selected(runs, block(row.header.number)).map(|code| H256(code.hash)))
}

fn identify<'source>(
    sources: impl Iterator<Item = (RangeInclusive<u32>, Option<&'source code::Source>)>,
    direction: Direction,
    charge: &mut Charge,
) -> Result<Vec<code::Identified>, shukuzo_store::StoreError> {
    if direction == Direction::Ascending {
        return code::identities(sources, charge);
    }
    let mut selected = Vec::new();
    for source in sources {
        charge.reserve(&mut selected, 1)?;
        selected.push(source);
    }
    selected.reverse();
    let bytes = selected.capacity() * size_of::<(RangeInclusive<u32>, Option<&code::Source>)>();
    let runs = code::identities(selected, charge)?;
    charge.shrink(bytes);
    Ok(runs)
}

fn append_runs(
    kept: &mut Vec<code::Identified>,
    runs: Vec<code::Identified>,
    direction: Direction,
    charge: &mut Charge,
) -> Result<(), SqlError> {
    let Some(capacity) = kept.len().checked_add(runs.len()) else {
        return Err(SqlError::CountOverflow);
    };
    if capacity > kept.capacity() {
        charge
            .grow((capacity - kept.capacity()) * size_of::<code::Identified>())
            .map_err(shukuzo_store::StoreError::from)?;
        let Ok(()) = kept.try_reserve_exact(runs.len()) else { return Err(SqlError::OutOfMemory) };
    }
    let released = runs.capacity() * size_of::<code::Identified>();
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
                overlap(range, &parents).map(|range| (range, source))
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

fn selected(runs: &[code::Identified], block: Option<u32>) -> Option<&code::Identity> {
    let number = block?;
    runs.get(runs.partition_point(|run| *run.states.end() < number))
        .and_then(|run| run.code.as_ref())
}

fn hash(capture: Option<&code::Capture>, block: u32) -> Option<H256> {
    capture?.source(block)?.1.map(code::Source::stored_hash)
}
