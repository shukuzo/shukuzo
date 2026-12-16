use core::ops::RangeInclusive;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, FixedSizeBinaryBuilder, RecordBatch, RecordBatchOptions, TimestampMillisecondArray,
    UInt32Array,
};
use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, DataFusionError, Result, ScalarValue, Statistics};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryReservation;
use datafusion::logical_expr::interval_arithmetic::Interval;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::analysis::{AnalysisContext, ExprBoundaries};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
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
use either::Either;
use shukuzo_store::{ReadView, import};

use crate::relation::{self, Exact};
use crate::session::control::StatementControl;
use crate::{preparation, session, table};

pub(crate) mod time;

#[cfg(test)]
mod tests;

/// A stored `blocks` column, in table order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlocksColumn {
    Block,
    Timestamp,
    Hash,
    ParentHash,
    StateRoot,
    ExtrinsicsRoot,
}

const _: () = assert!(
    size_of::<BlocksColumn>() == size_of::<u8>(),
    "a column is one byte, so the projected column lists stay small",
);

/// The width of a hash column, in bytes.
const HASH_WIDTH: i32 = 32;

/// The counters of a scan: header bytes fetched, header payloads read and header logical decodes.
const COUNTERS: usize = 3;

impl BlocksColumn {
    const ALL: [Self; 6] = [
        Self::Block,
        Self::Timestamp,
        Self::Hash,
        Self::ParentHash,
        Self::StateRoot,
        Self::ExtrinsicsRoot,
    ];

    pub(crate) fn field(self) -> Field {
        match self {
            Self::Block => Field::new("block", DataType::UInt32, false),
            Self::Hash => hash_field("hash"),
            Self::ParentHash => hash_field("parent_hash"),
            Self::StateRoot => hash_field("state_root"),
            Self::ExtrinsicsRoot => hash_field("extrinsics_root"),
            Self::Timestamp => Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
                true,
            ),
        }
    }

    const fn needs_header(self) -> bool {
        !matches!(self, Self::Block | Self::Timestamp)
    }

    const fn width(self) -> usize {
        match self {
            Self::Block => size_of::<u32>(),
            Self::Timestamp => size_of::<i64>() + 1,
            Self::Hash | Self::ParentHash | Self::StateRoot | Self::ExtrinsicsRoot => {
                size_of::<sp_core::H256>()
            }
        }
    }
}

fn hash_field(name: &str) -> Field {
    Field::new(name, DataType::FixedSizeBinary(HASH_WIDTH), false)
}

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(Vec::from(BlocksColumn::ALL.map(BlocksColumn::field))))
}

pub(crate) fn table(
    preparation: &Arc<preparation::Preparation>,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    shukuzo_store::availability::requested(&blocks, preparation.head())
        .map_err(crate::error::external("blocks"))?;
    let source = preparation.blocks().map_err(crate::error::external("blocks"))?;
    source.require_headers(&blocks).map_err(crate::error::external("blocks"))?;
    let source = BlocksTable {
        view: preparation.view().clone(),
        source,
        range: blocks,
        columns: Vec::from(BlocksColumn::ALL),
        schema: fields(),
        reverse: false,
        limit: None,
    };
    let plan = LogicalPlanBuilder::scan(
        "blocks",
        datafusion::datasource::provider_as_source(Arc::new(source)),
        None,
    )?;
    Ok(ViewTable::new(plan.build()?, None))
}

#[derive(Debug, Clone)]
pub(crate) struct BlocksTable {
    view: ReadView,
    source: Arc<import::Blocks>,
    /// The captured blocks the pushed block and timestamp filters select, each with a header.
    range: RangeInclusive<u32>,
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
            let exact = match relation::block_span(filter, "block", session::STATEMENT) {
                Some((_, exact)) => Some(exact),
                None => {
                    match relation::span(filter, "timestamp", time::literal, session::STATEMENT) {
                        Some((_, exact)) => Some(exact),
                        None => relation::hash_equality(filter, "hash", session::STATEMENT)
                            .map(|(_, exact)| exact),
                    }
                }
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
        let range = self.narrow_range(filters)?;
        if columns.contains(&BlocksColumn::Timestamp) {
            time::require(
                self.view.clock().map_err(crate::error::external("timestamp"))?.as_ref(),
                &range,
                "block",
            )?;
        }
        if range.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let order = columns.iter().position(|column| *column == BlocksColumn::Block).map(|index| {
            [PhysicalSortExpr::new(
                Arc::new(Column::new("block", index)),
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
                view: self.view.clone(),
                source: Arc::clone(&self.source),
                range,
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
pub(crate) struct Scan {
    source: BlocksTable,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    fetch: Option<usize>,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Blocks: block={}..={}", self.source.range.start(), self.source.range.end())
    }
}

impl Scan {
    pub(crate) fn describe(&self) -> Option<String> {
        if !self.source.columns.iter().copied().any(BlocksColumn::needs_header) {
            return None;
        }
        let range = self.source.selected(self.limit())?;
        Some(session::execution::blocks(&range, None))
    }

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
            "block",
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
            view: self.source.view.clone(),
            source: Arc::clone(&self.source.source),
            range: self.source.range.clone(),
            columns: self.source.columns.clone(),
            schema: Arc::clone(&self.source.schema),
            reverse: self.source.reverse,
            limit: self.limit(),
        };
        Ok(datafusion::physical_plan::coop::make_cooperative(
            source.execute(context, Some(&self.metrics)),
        ))
    }
}

impl BlocksTable {
    /// `range` narrowed by pushed block, hash, and timestamp filters.
    fn narrow_range(&self, filters: &[Expr]) -> Result<RangeInclusive<u32>> {
        let mut range = self.range.clone();
        for filter in filters {
            if let Some(selected) = narrowed_bounds(filter, "block", range.clone()) {
                range = selected;
            }
            if !range.is_empty()
                && let Some((hash, _)) = relation::hash_equality(filter, "hash", session::STATEMENT)
            {
                range = match self
                    .view
                    .finalized_number(&hash)
                    .map_err(crate::error::external("blocks"))?
                {
                    Some(number) if range.contains(&number) => number..=number,
                    Some(_) | None => RangeInclusive::new(1, 0),
                };
            }
        }
        self.timed(filters, range)
    }

    /// `range` cut to the blocks whose time each timestamp bound of `filters` admits.
    fn timed(
        &self,
        filters: &[Expr],
        mut range: RangeInclusive<u32>,
    ) -> Result<RangeInclusive<u32>> {
        for filter in filters {
            if let Some((times, _)) =
                relation::span(filter, "timestamp", time::literal, session::STATEMENT)
                && !range.is_empty()
            {
                range = time::narrowed(
                    self.view.clock().map_err(crate::error::external("timestamp"))?.as_ref(),
                    range,
                    &times,
                    filter,
                    "block",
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
            ["header_bytes_fetched", "header_payloads_read", "header_logical_decodes"]
                .map(|name| MetricBuilder::new(metrics).counter(name, 0))
        });
        let source = self.clone();
        let batch_size = context.session_config().batch_size();
        let control = context.session_config().get_extension::<StatementControl>();
        table::stream("block", Arc::clone(&self.schema), context, move |pending| {
            let memory = Arc::clone(pending);
            let width = source.columns.iter().map(|column| column.width()).sum::<usize>();
            let step = batch_size.min(table::BATCH_BYTES / width.max(1));
            let mut remaining = source.selected(source.limit);
            Ok(core::iter::from_fn(move || {
                let batch = source.next_batch(&mut remaining, step)?;
                Some(source.batch(batch, &memory, counters.as_ref(), control.as_deref()))
            }))
        })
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

    fn next_batch(
        &self,
        remaining: &mut Option<RangeInclusive<u32>>,
        step: usize,
    ) -> Option<RangeInclusive<u32>> {
        let (start, end) = remaining.take()?.into_inner();
        let span = u32::try_from(step - 1).expect("one batch fits u32").min(end - start);
        if self.reverse {
            let first = end - span;
            if first > start {
                *remaining = Some(start..=first - 1);
            }
            Some(first..=end)
        } else {
            let last = start + span;
            if last < end {
                *remaining = Some(last + 1..=end);
            }
            Some(start..=last)
        }
    }

    fn numbers(
        &self,
        range: RangeInclusive<u32>,
    ) -> Either<core::iter::Rev<RangeInclusive<u32>>, RangeInclusive<u32>> {
        if self.reverse { Either::Left(range.rev()) } else { Either::Right(range) }
    }

    fn batch(
        &self,
        range: RangeInclusive<u32>,
        memory: &MemoryReservation,
        counters: Option<&[Count; COUNTERS]>,
        control: Option<&StatementControl>,
    ) -> Result<RecordBatch> {
        let rows = count(&range);
        let _ = memory.free();
        let mut hashes = Vec::new();
        for &column in &self.columns {
            let bytes = match column {
                BlocksColumn::Block => rows * column.width() + size_of::<UInt32Array>(),
                BlocksColumn::Timestamp => {
                    rows * size_of::<i64>()
                        + rows.div_ceil(8)
                        + ROUNDING
                        + size_of::<TimestampMillisecondArray>()
                }
                BlocksColumn::Hash
                | BlocksColumn::ParentHash
                | BlocksColumn::StateRoot
                | BlocksColumn::ExtrinsicsRoot => rows * column.width() + ROUNDING,
            };
            memory.try_grow(bytes)?;
            if column.needs_header() {
                hashes.push((column, FixedSizeBinaryBuilder::with_capacity(rows, HASH_WIDTH)));
            }
        }
        if !hashes.is_empty() {
            let mut reads = shukuzo_store::file::Reads::default();
            let scanned = self.headers(&range, memory, &mut hashes, &mut reads);
            if let Some(control) = control {
                control.record_range(range.clone());
                control.add_bytes_fetched(reads.requested_bytes);
            }
            if let Some(counters) = counters {
                // reason: both arrays carry the three header counters in the same order.
                for (counter, amount) in counters.iter().zip([
                    reads.requested_bytes,
                    reads.unit_decodes,
                    reads.logical_decodes,
                ]) {
                    counter
                        .add(usize::try_from(amount).expect("a byte count fits the address space"));
                }
            }
            scanned?;
        }
        let mut hashes = hashes.into_iter();
        let mut columns = Vec::with_capacity(self.columns.len());
        for column in &self.columns {
            let array: ArrayRef = match column {
                BlocksColumn::Block => {
                    Arc::new(UInt32Array::from_iter_values(self.numbers(range.clone())))
                }
                BlocksColumn::Timestamp => time::array(
                    self.view.clock().map_err(crate::error::external("timestamp"))?.as_ref(),
                    rows,
                    self.numbers(range.clone()).map(Some),
                )
                .map_err(crate::error::external("timestamp"))?,
                BlocksColumn::Hash
                | BlocksColumn::ParentHash
                | BlocksColumn::StateRoot
                | BlocksColumn::ExtrinsicsRoot => {
                    let (_, mut builder) =
                        hashes.next().expect("one builder for each projected hash");
                    Arc::new(builder.finish())
                }
            };
            columns.push(array);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    fn headers(
        &self,
        range: &RangeInclusive<u32>,
        memory: &MemoryReservation,
        hashes: &mut [(BlocksColumn, FixedSizeBinaryBuilder)],
        reads: &mut shukuzo_store::file::Reads,
    ) -> Result<()> {
        let direction =
            if self.reverse { import::Direction::Reverse } else { import::Direction::Forward };
        let mut steps =
            self.source.headers(range.clone(), direction, import::HeaderProof::Omit, Some(reads));
        let mut previous = None;
        let mut largest = 0;
        for required in self.numbers(range.clone()) {
            let (row, held) = match steps.next() {
                Some(Ok(pair)) if pair.0.header.number == required => pair,
                Some(Ok(_)) | None => {
                    return Err(crate::error::external("block")(
                        shukuzo_store::StoreError::MissingHeader { block: required },
                    ));
                }
                Some(Err(error)) => return Err(crate::error::external("block")(error)),
            };
            if held.bytes() > largest {
                memory.try_grow(held.bytes() - largest)?;
                largest = held.bytes();
            }
            for (column, builder) in &mut *hashes {
                self.append_hash(*column, builder, &row, range, previous.as_ref())?;
            }
            previous = Some(row.header.parent_hash);
        }
        memory.shrink(largest);
        Ok(())
    }

    fn append_hash(
        &self,
        column: BlocksColumn,
        builder: &mut FixedSizeBinaryBuilder,
        row: &shukuzo_store::finality::Row,
        range: &RangeInclusive<u32>,
        previous: Option<&sp_core::H256>,
    ) -> Result<()> {
        let required = row.header.number;
        match column {
            BlocksColumn::Hash => {
                // Each child supplies its parent's hash. Only the newest row needs hashing.
                if !self.reverse && required != *range.start() {
                    builder.append_value(row.header.parent_hash.as_bytes())?;
                }
                if required == *range.end() {
                    builder.append_value(sp_core::hashing::blake2_256(&row.encoded))?;
                } else if self.reverse {
                    builder.append_value(previous.expect("the child was read first").as_bytes())?;
                }
            }
            BlocksColumn::ParentHash => builder.append_value(row.header.parent_hash.as_bytes())?,
            BlocksColumn::StateRoot => builder.append_value(row.header.state_root.as_bytes())?,
            BlocksColumn::ExtrinsicsRoot => {
                builder.append_value(row.header.extrinsics_root.as_bytes())?
            }
            BlocksColumn::Timestamp | BlocksColumn::Block => {
                unreachable!("these columns need no header")
            }
        }

        Ok(())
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
    let context = datafusion::physical_expr::analysis::analyze(filter, context, schema)?;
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
    let (span, Exact::Yes) = relation::block_span(filter, name, session::STATEMENT)? else {
        return None;
    };
    Some(relation::clamp_blocks(&span, blocks))
}

/// The integer range covering every block `filter` can admit, including inexact hulls.
pub(crate) fn narrowed_bounds(
    filter: &Expr,
    name: &str,
    blocks: RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let (span, _) = relation::block_span(filter, name, session::STATEMENT)?;
    Some(relation::clamp_blocks(&span, blocks))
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
    if column == BlocksColumn::Block {
        statistics.with_null_count(Precision::Exact(0))
    } else {
        statistics
    }
}

/// The bytes by which a column's buffers can exceed what they hold.
const ROUNDING: usize = 256;
