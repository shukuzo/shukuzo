use core::ops::RangeInclusive;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, FixedSizeBinaryBuilder, RecordBatch, RecordBatchOptions,
    TimestampMillisecondArray, UInt32Array,
};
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
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use either::Either;
use shukuzo_core::decode::program::bytes;
use shukuzo_core::memory::Charge;
use shukuzo_store::{ReadView, import};

use crate::predicate::{self, Predicate};
use crate::relation::{self, Exact};
use crate::session::control::StatementControl;
use crate::{history, session, table};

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
    Header,
}

const _: () = assert!(
    size_of::<BlocksColumn>() == size_of::<u8>(),
    "a column is one byte, so the projected column lists stay small",
);

/// The width of a hash column, in bytes.
pub(crate) const HASH_WIDTH: i32 = 32;

/// The counters of a scan: header bytes fetched, header payloads read and header logical decodes.
const COUNTERS: usize = 3;

impl BlocksColumn {
    const ALL: [Self; 7] = [
        Self::Block,
        Self::Timestamp,
        Self::Hash,
        Self::ParentHash,
        Self::StateRoot,
        Self::ExtrinsicsRoot,
        Self::Header,
    ];

    pub(crate) fn field(self) -> Field {
        match self {
            Self::Block => Field::new("block", DataType::UInt32, false),
            Self::Hash => hash_field("hash"),
            Self::ParentHash => hash_field("parent_hash"),
            Self::StateRoot => hash_field("state_root"),
            Self::ExtrinsicsRoot => hash_field("extrinsics_root"),
            Self::Header => Field::new("header", DataType::Binary, false),
            Self::Timestamp => Field::new(
                "timestamp",
                DataType::Timestamp(TimeUnit::Millisecond, Some(Arc::from("UTC"))),
                true,
            ),
        }
    }

    fn filtered(predicate: Option<&Predicate>) -> impl Iterator<Item = Self> {
        Self::ALL.into_iter().filter(move |column| {
            predicate.is_some_and(|filter| filter.schema.index_of(column.field().name()).is_ok())
        })
    }

    const fn needs_header(self) -> bool {
        !matches!(self, Self::Block | Self::Timestamp)
    }

    const fn bytes(self, rows: usize) -> usize {
        match self {
            Self::Block => rows * self.width() + size_of::<UInt32Array>(),
            Self::Timestamp => {
                rows * size_of::<i64>()
                    + rows.div_ceil(8)
                    + ROUNDING
                    + size_of::<TimestampMillisecondArray>()
            }
            Self::Header
            | Self::Hash
            | Self::ParentHash
            | Self::StateRoot
            | Self::ExtrinsicsRoot => rows * self.width() + ROUNDING,
        }
    }

    const fn width(self) -> usize {
        match self {
            Self::Block => size_of::<u32>(),
            Self::Header => size_of::<i32>(),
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
    view: ReadView,
    head: shukuzo_store::finality::Finalized,
    name: datafusion::common::TableReference,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    shukuzo_store::availability::requested(&blocks, &head)
        .map_err(crate::error::external("blocks"))?;
    let source = BlocksTable {
        view,
        head,
        name,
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
    head: shukuzo_store::finality::Finalized,
    name: datafusion::common::TableReference,
    /// The blocks selected by the pushed filters.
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
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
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
        let predicate = Predicate::compile(
            state,
            &self.schema,
            filters
                .iter()
                .filter(|filter| !predicate::ranged(filter) && !predicate::hashed(filter)),
        )?;
        if range.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let properties = Arc::new(
            time::ordered(crate::order::properties(&schema, &["block"]), &self.view, &range)?
                .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Arc::new(Scan {
            source: Self {
                view: self.view.clone(),
                head: self.head.clone(),
                name: self.name.clone(),
                range,
                columns,
                schema,
                reverse: self.reverse,
                limit,
            },
            predicate,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scan {
    source: BlocksTable,
    predicate: Option<Arc<Predicate>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Blocks: block={}..={}", self.source.range.start(), self.source.range.end())
    }
}

impl Scan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<RangeInclusive<u32>> {
        if self.predicate.is_some() {
            return None;
        }
        Some(self.source.range.clone())
    }

    pub(crate) fn describe(&self) -> Result<Option<String>> {
        if !self
            .source
            .columns
            .iter()
            .copied()
            .chain(BlocksColumn::filtered(self.predicate.as_deref()))
            .any(BlocksColumn::needs_header)
        {
            return Ok(None);
        }
        let mut detail = session::execution::blocks(&self.source.range);
        predicate::describe(
            &mut detail,
            self.source.direction(),
            self.source.limit,
            self.predicate.as_deref(),
        )?;
        Ok(Some(detail))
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
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if let Some(predicate) = &self.predicate {
            return f(&predicate.expression);
        }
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
        let rows = self.source.selected(self.source.limit).as_ref().map(count).unwrap_or(0);
        Ok(Arc::new(Statistics {
            num_rows: if self.predicate.is_some() {
                Precision::Absent
            } else if self.source.kept(&self.source.range) {
                Precision::Exact(rows)
            } else {
                Precision::Inexact(rows)
            },
            total_byte_size: Precision::Absent,
            column_statistics: self.source.columns.iter().copied().map(nulls).collect(),
        }))
    }
    fn fetch(&self) -> Option<usize> {
        self.source.limit
    }
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut scan = self.clone();
        scan.source.limit = crate::order::fetch(self.source.limit, limit);
        Some(Arc::new(scan))
    }
    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        crate::order::pushdown(self, order, |direction, properties| {
            let mut scan = self.clone();
            scan.source.reverse = direction == import::Direction::Reverse;
            scan.properties = properties;
            Arc::new(scan)
        })
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(String::from("Blocks has one partition")));
        }
        Ok(datafusion::physical_plan::coop::make_cooperative(self.source.execute(
            context,
            Some(&self.metrics),
            self.predicate.clone(),
        )))
    }
}

struct Headers<'batch> {
    context: &'batch TaskContext,
    file: &'batch RangeInclusive<u32>,
    source: &'batch mut Option<(RangeInclusive<u32>, Arc<import::Blocks>)>,
    memory: &'batch MemoryReservation,
    counters: Option<&'batch [Count; COUNTERS]>,
    control: Option<&'batch StatementControl>,
    held: Option<Vec<shukuzo_store::finality::Row>>,
}

impl Headers<'_> {
    fn record(&self, reads: &shukuzo_store::file::Reads) {
        if let Some(control) = self.control {
            control.add_bytes_fetched(reads.requested_bytes);
        }
        if let Some(counters) = self.counters {
            // reason: both arrays carry the three header counters in the same order.
            for (counter, amount) in counters.iter().zip([
                reads.requested_bytes,
                reads.unit_decodes,
                reads.logical_decodes,
            ]) {
                counter.add(usize::try_from(amount).expect("a byte count fits the address space"));
            }
        }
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
                )?;
            }
        }
        Ok(range)
    }

    fn execute(
        &self,
        context: Arc<TaskContext>,
        metrics: Option<&ExecutionPlanMetricsSet>,
        predicate: Option<Arc<Predicate>>,
    ) -> SendableRecordBatchStream {
        let counters = metrics.map(|metrics| {
            ["header_bytes_fetched", "header_payloads_read", "header_logical_decodes"]
                .map(|name| MetricBuilder::new(metrics).counter(name, 0))
        });
        let source = self.clone();
        let batch_size = context.session_config().batch_size();
        let control = context.session_config().get_extension::<StatementControl>();
        table::stream("block", Arc::clone(&self.schema), Arc::clone(&context), move |pending| {
            let memory = Arc::clone(pending);
            let filter_columns: Vec<_> = BlocksColumn::filtered(predicate.as_deref()).collect();
            let width = source
                .columns
                .iter()
                .chain(&filter_columns)
                .map(|column| column.width())
                .sum::<usize>();
            let step = batch_size.min(table::BATCH_BYTES / width.max(1));
            let mut from = source.view.lowest_number().unwrap_or(1);
            if source.columns.contains(&BlocksColumn::Timestamp)
                || filter_columns.contains(&BlocksColumn::Timestamp)
            {
                let clock = source.view.clock().map_err(crate::error::external("timestamp"))?;
                from = from.max(*clock.blocks().start());
            }
            let mut remaining = source.selected(None);
            let mut left = source.limit.unwrap_or(usize::MAX);
            let retain = filter_columns.iter().copied().any(BlocksColumn::needs_header)
                && source.columns.iter().copied().any(BlocksColumn::needs_header);
            let mut condition = match predicate {
                Some(predicate) => Some((predicate, table::charge(Arc::new(memory.new_empty()))?)),
                None => None,
            };
            let mut captured = None;
            Ok(core::iter::from_fn(move || {
                if left == 0 {
                    return None;
                }
                let (file, range) = source.next_batch(&mut remaining, step.min(left), from)?;
                let _ = memory.free();
                let mut input = Headers {
                    context: &context,
                    file: &file,
                    source: &mut captured,
                    memory: &memory,
                    counters: counters.as_ref(),
                    control: control.as_deref(),
                    held: if retain { Some(Vec::new()) } else { None },
                };
                let batch = source.filtered(&range, &filter_columns, &mut condition, &mut input);
                if let Ok(batch) = &batch {
                    left -= batch.num_rows();
                }
                Some(batch)
            }))
        })
    }

    fn filtered(
        &self,
        range: &RangeInclusive<u32>,
        columns: &[BlocksColumn],
        condition: &mut Option<(Arc<Predicate>, Charge)>,
        input: &mut Headers<'_>,
    ) -> Result<RecordBatch> {
        if self.columns.contains(&BlocksColumn::Timestamp)
            || columns.contains(&BlocksColumn::Timestamp)
        {
            time::require(&self.view, range, &self.range)?;
        }
        self.require(range)?;
        let mut rows = Vec::new();
        let mut window;
        let selected = if let Some((predicate, scratch)) = condition {
            window = scratch.split(0);
            window.reserve(&mut rows, count(range)).map_err(crate::error::external("blocks"))?;
            rows.extend(self.numbers(range.clone()));
            let batch = self.batch(range, columns, &predicate.schema, None, input)?;
            predicate.retain(&batch, &mut rows, &mut window)?;
            Some(rows.as_slice())
        } else {
            None
        };
        self.batch(range, &self.columns, &self.schema, selected, input)
    }

    const fn direction(&self) -> import::Direction {
        if self.reverse { import::Direction::Reverse } else { import::Direction::Forward }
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

    fn kept(&self, range: &RangeInclusive<u32>) -> bool {
        *range.end() == 0
            || self.view.lowest_number().is_some_and(|from| (*range.start()).max(1) >= from)
    }

    fn next_batch(
        &self,
        remaining: &mut Option<RangeInclusive<u32>>,
        step: usize,
        from: u32,
    ) -> Option<(RangeInclusive<u32>, RangeInclusive<u32>)> {
        let range = remaining.take()?;
        let direction = self.direction();
        let mut file = history::coverage(&self.view, &range, direction);
        let at = history::first(&file, direction);
        let span = u32::try_from(step - 1).expect("one batch fits u32");
        let batch = if self.reverse {
            if from <= at && from > 1 {
                file = (*file.start()).max(from)..=at;
            }
            (*file.start()).max(at.saturating_sub(span))..=at
        } else if at == 0 && from > 1 {
            file = 0..=0;
            0..=0
        } else {
            at..=(*file.end()).min(at.saturating_add(span))
        };
        *remaining = history::after(&range, &batch, direction);
        Some((file, batch))
    }

    fn numbers(
        &self,
        range: RangeInclusive<u32>,
    ) -> Either<core::iter::Rev<RangeInclusive<u32>>, RangeInclusive<u32>> {
        if self.reverse { Either::Left(range.rev()) } else { Either::Right(range) }
    }

    fn require(&self, range: &RangeInclusive<u32>) -> Result<()> {
        if !self.kept(range) {
            let name = &self.name;
            let head = self.head.header().number;
            if let Some(from) = self.view.lowest_number()
                && from <= head
            {
                let message = format!("{name}: this node keeps blocks {from} to {head}.");
                return Err(crate::error::converted(crate::error::SqlError::BlockNotKept(
                    message.into_boxed_str(),
                )));
            }
            return Err(crate::error::external("blocks")(
                shukuzo_store::StoreError::MissingHeader {
                    block: if self.reverse { *range.end() } else { *range.start() },
                },
            ));
        }
        Ok(())
    }

    fn batch(
        &self,
        range: &RangeInclusive<u32>,
        fields: &[BlocksColumn],
        schema: &SchemaRef,
        selected: Option<&[u32]>,
        input: &mut Headers<'_>,
    ) -> Result<RecordBatch> {
        let memory = input.memory;
        let numbers = match selected {
            Some(values) => Either::Left(values.iter().copied()),
            None => Either::Right(self.numbers(range.clone())),
        };
        let rows = match selected {
            Some(values) => values.len(),
            None => count(range),
        };
        let mut hashes = Vec::new();
        let mut headers = None;
        for &column in fields {
            memory.try_grow(column.bytes(rows))?;
            if column == BlocksColumn::Header {
                let payload = table::charge(Arc::new(memory.new_empty()))?;
                headers = Some((BinaryBuilder::with_capacity(rows, 0), payload));
            } else if column.needs_header() {
                hashes.push((column, FixedSizeBinaryBuilder::with_capacity(rows, HASH_WIDTH)));
            }
        }
        if !hashes.is_empty() || headers.is_some() {
            let mut reads = shukuzo_store::file::Reads::default();
            let scanned = self.read_headers(
                range,
                selected,
                input,
                &mut hashes,
                headers.as_mut(),
                &mut reads,
            );
            input.record(&reads);
            scanned?;
        }
        let mut hashes = hashes.into_iter();
        let mut columns = Vec::with_capacity(fields.len());
        for column in fields {
            let array: ArrayRef = match column {
                BlocksColumn::Header => {
                    let (builder, _) = headers.as_mut().expect("a projected header has a builder");
                    Arc::new(builder.finish())
                }
                BlocksColumn::Block => Arc::new(UInt32Array::from_iter_values(numbers.clone())),
                BlocksColumn::Timestamp => time::array(
                    self.view.clock().map_err(crate::error::external("timestamp"))?.as_ref(),
                    rows,
                    numbers.clone().map(Some),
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
            Arc::clone(schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    fn read_headers(
        &self,
        range: &RangeInclusive<u32>,
        selected: Option<&[u32]>,
        input: &mut Headers<'_>,
        hashes: &mut [(BlocksColumn, FixedSizeBinaryBuilder)],
        mut headers: Option<&mut (BinaryBuilder, Charge)>,
        reads: &mut shukuzo_store::file::Reads,
    ) -> Result<()> {
        if selected.is_none_or(|rows| !rows.is_empty())
            && !input.source.as_ref().is_some_and(|(covered, _)| {
                covered.contains(range.start()) && covered.contains(range.end())
            })
        {
            let request = import::Requested {
                entries: std::collections::BTreeSet::new(),
                blocks: input.file.clone(),
            };
            crate::probe::reach(crate::probe::Site::BeforeHistory {
                config: input.context.session_config(),
            });
            let query = history::query(input.context.memory_pool())?;
            let history = self
                .view
                .history(&self.head, &[request], Some(&query))
                .map_err(crate::error::external("tables"))?;
            *input.source = Some((input.file.clone(), history.blocks()));
        }
        let Some(rows) = selected else {
            return self.headers(range, range, input, hashes, headers, reads);
        };
        for group in rows.chunk_by(|left, right| left.abs_diff(*right) == 1) {
            let first = *group.first().expect("a group is nonempty");
            let last = *group.last().expect("a group is nonempty");
            let span = first.min(last)..=first.max(last);
            self.headers(&span, range, input, hashes, headers.as_deref_mut(), reads)?;
        }
        Ok(())
    }

    fn headers(
        &self,
        range: &RangeInclusive<u32>,
        entire: &RangeInclusive<u32>,
        input: &mut Headers<'_>,
        hashes: &mut [(BlocksColumn, FixedSizeBinaryBuilder)],
        mut headers: Option<&mut (BinaryBuilder, Charge)>,
        reads: &mut shukuzo_store::file::Reads,
    ) -> Result<()> {
        let memory = input.memory;
        let mut steps = if input.held.as_ref().is_some_and(|rows| !rows.is_empty()) {
            None
        } else {
            if let Some(control) = input.control {
                control.record_range(range.clone());
            }
            if let Some(held) = &mut input.held {
                memory.try_grow(count(range) * size_of::<shukuzo_store::finality::Row>())?;
                held.reserve(count(range));
            }
            let (_, source) = input.source.as_ref().expect("the file has captured its headers");
            Some(source.headers(
                range.clone(),
                self.direction(),
                import::HeaderProof::Omit,
                Some(reads),
            ))
        };
        let mut previous = None;
        let mut largest = 0;
        for required in self.numbers(range.clone()) {
            let fresh;
            let row = if let Some(steps) = &mut steps {
                let (row, held) = match steps.next() {
                    Some(Ok(pair)) if pair.0.header.number == required => pair,
                    Some(Ok(_)) | None => {
                        return Err(crate::error::external("block")(
                            shukuzo_store::StoreError::MissingHeader { block: required },
                        ));
                    }
                    Some(Err(error)) => return Err(crate::error::external("block")(error)),
                };
                if input.held.is_none() && held.bytes() > largest {
                    memory.try_grow(held.bytes() - largest)?;
                    largest = held.bytes();
                }
                if let Some(saved) = &mut input.held {
                    memory.try_grow(held.bytes())?;
                    saved.push(row);
                    saved.last().expect("the row just pushed")
                } else {
                    fresh = row;
                    &fresh
                }
            } else {
                let offset =
                    if self.reverse { entire.end() - required } else { required - entire.start() };
                input
                    .held
                    .as_ref()
                    .expect("the predicate saved its headers")
                    .get(usize::try_from(offset).expect("a batch fits usize"))
                    .expect("the predicate read every header")
            };
            if let Some((builder, charge)) = &mut headers {
                bytes::append(builder, &row.encoded, charge)
                    .map_err(crate::error::external("block"))?;
            }
            for (column, builder) in &mut *hashes {
                self.append_hash(*column, builder, row, range, previous.as_ref())?;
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
            BlocksColumn::Timestamp | BlocksColumn::Block | BlocksColumn::Header => {
                unreachable!("only hash columns have hash builders")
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
