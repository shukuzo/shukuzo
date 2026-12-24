use core::ops::RangeInclusive;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BinaryBuilder, FixedSizeBinaryBuilder, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{ColumnStatistics, DataFusionError, Result, Statistics};
use datafusion::execution::TaskContext;
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
    SortOrderPushdownResult,
};
use either::Either;
use parity_scale_codec::{Compact, Decode};
use shukuzo_core::decode::program;
use shukuzo_core::memory::Charge;
use shukuzo_store::{StoreError, import};
use sp_core::H256;

use crate::block::set::BlockSet;
use crate::boundary::Client;
use crate::predicate::{self, Predicate};
use crate::pruning::Pruning;
use crate::session::control::StatementControl;
use crate::{history, relation, table};

pub(crate) mod set;
pub(crate) mod time;

#[cfg(test)]
mod tests;

/// A stored `blocks` column, in table order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlocksColumn {
    Block,
    Timestamp,
    Hash(HashColumn),
    Header,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HashColumn {
    Block,
    Parent,
    StateRoot,
    ExtrinsicsRoot,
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
        Self::Hash(HashColumn::Block),
        Self::Hash(HashColumn::Parent),
        Self::Hash(HashColumn::StateRoot),
        Self::Hash(HashColumn::ExtrinsicsRoot),
        Self::Header,
    ];

    pub(crate) fn field(self) -> Field {
        match self {
            Self::Block => Field::new("block", DataType::UInt32, false),
            Self::Hash(HashColumn::Block) => hash_field("hash"),
            Self::Hash(HashColumn::Parent) => hash_field("parent_hash"),
            Self::Hash(HashColumn::StateRoot) => hash_field("state_root"),
            Self::Hash(HashColumn::ExtrinsicsRoot) => hash_field("extrinsics_root"),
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

    const fn width(self) -> usize {
        match self {
            Self::Block => size_of::<u32>(),
            Self::Header => size_of::<i32>(),
            Self::Timestamp => size_of::<i64>() + 1,
            Self::Hash(_) => size_of::<H256>(),
        }
    }
}

fn hash_field(name: &str) -> Field {
    Field::new(name, DataType::FixedSizeBinary(HASH_WIDTH), false)
}

pub(crate) fn fields() -> SchemaRef {
    Arc::new(Schema::new(Vec::from(BlocksColumn::ALL.map(BlocksColumn::field))))
}

pub(crate) fn provider(
    client: Arc<Client>,
    name: datafusion::common::TableReference,
    blocks: RangeInclusive<u32>,
) -> Result<ViewTable> {
    shukuzo_store::availability::through(&blocks, client.open().head.number)
        .map_err(crate::error::external("blocks"))?;
    let source = BlocksTable {
        client,
        name,
        blocks: BlockSet::from(blocks),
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
    client: Arc<Client>,
    name: datafusion::common::TableReference,
    /// The blocks selected by the pushed filters.
    blocks: BlockSet,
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
        projection: Option<&[usize]>,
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
        let blocks = self.narrow_blocks(filters)?;
        let predicate = Predicate::compile(
            state,
            &self.schema,
            filters
                .iter()
                .filter(|filter| !predicate::ranged(filter) && !predicate::hashed(filter)),
        )?;
        if blocks.is_empty() {
            return Ok(Arc::new(EmptyExec::new(schema)));
        }
        let properties = Arc::new(
            time::order(
                crate::order::properties(&schema, &["block"]),
                &self.client,
                &blocks.hull(),
            )?
            .with_scheduling_type(SchedulingType::Cooperative),
        );
        Ok(Arc::new(Scan {
            source: Self {
                client: Arc::clone(&self.client),
                name: self.name.clone(),
                blocks,
                columns,
                schema,
                reverse: self.reverse,
                limit,
            },
            predicate,
            pruning: Pruning::default(),
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Scan {
    source: BlocksTable,
    predicate: Option<Arc<Predicate>>,
    pruning: Pruning,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl DisplayAs for Scan {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let blocks = self.source.blocks.hull();
        write!(f, "Blocks: block={}..={}", blocks.start(), blocks.end())
    }
}

impl Scan {
    pub(crate) fn unfiltered_blocks(&self) -> Option<&BlockSet> {
        if self.predicate.is_some() || !self.pruning.is_empty() {
            None
        } else {
            Some(&self.source.blocks)
        }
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
        let blocks = self.source.blocks.clone();
        let Some(mut detail) = self.pruning.describe(blocks, &self.source.schema)? else {
            return Ok(None);
        };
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
            return Err(crate::error::defect("Blocks has no inputs"));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        self.pruning.visit(self.predicate.as_deref(), f)
    }
    fn handle_child_pushdown_result(
        &self,
        _phase: FilterPushdownPhase,
        child_pushdown_result: ChildPushdownResult,
        _config: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        Ok(Pruning::pushdown(
            self.clone(),
            &child_pushdown_result,
            |name| name == "block",
            |scan| &mut scan.pruning,
        ))
    }
    // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        let mut scan = self.as_ref().clone();
        scan.pruning = Pruning::default();
        Ok(Arc::new(scan))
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
        let rows = self.source.blocks.count().min(self.source.limit.unwrap_or(usize::MAX));
        Ok(Arc::new(Statistics {
            num_rows: if self
                .unfiltered_blocks()
                .is_some_and(|blocks| self.source.kept(&blocks.hull()))
            {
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
        if limit.is_some() {
            scan.pruning = Pruning::default();
        }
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
            return Err(crate::error::defect("Blocks has one partition"));
        }
        Ok(datafusion::physical_plan::coop::make_cooperative(self.source.execute(
            context,
            &self.metrics,
            self.predicate.clone(),
            self.pruning.clone(),
        )))
    }
}

// The node validated the entire header. Only the fixed fields before the digest are projected.
#[derive(Decode)]
struct Header {
    parent_hash: H256,
    number: Compact<u32>,
    state_root: H256,
    extrinsics_root: H256,
}

struct Headers<'batch> {
    context: &'batch TaskContext,
    file: &'batch RangeInclusive<u32>,
    source: &'batch mut Option<(history::Capture, RangeInclusive<u32>)>,
    counters: &'batch [Count; COUNTERS],
    control: Option<&'batch StatementControl>,
    held: Vec<Vec<u8>>,
}

impl Headers<'_> {
    fn record(&self, reads: &[u64; COUNTERS]) {
        if let Some(control) = self.control {
            let &[bytes, _, _] = reads;
            control.add_bytes_fetched(bytes);
        }

        // reason: both arrays carry the three header counters in the same order.
        for (counter, &amount) in self.counters.iter().zip(reads) {
            counter.add(usize::try_from(amount).expect("a byte count fits the address space"));
        }
    }
}

/// The blocks of `blocks` that pushed block and timestamp filters admit.
pub(crate) fn narrow(client: &Client, blocks: BlockSet, filters: &[Expr]) -> Result<BlockSet> {
    timed(client, relation::narrowed(blocks, filters, "block"), filters)
}

fn timed(client: &Client, mut blocks: BlockSet, filters: &[Expr]) -> Result<BlockSet> {
    for filter in filters {
        if !blocks.is_empty()
            && let Some((times, _)) = relation::span(filter, "timestamp", time::literal)
        {
            blocks = blocks.within(&time::select(client, blocks.hull(), &times, filter)?);
        }
    }
    Ok(blocks)
}

impl BlocksTable {
    /// The blocks that pushed block, hash, and timestamp filters admit.
    fn narrow_blocks(&self, filters: &[Expr]) -> Result<BlockSet> {
        let mut blocks = relation::narrowed(self.blocks.clone(), filters, "block");
        for filter in filters {
            if !blocks.is_empty()
                && let Some((hash, _)) = relation::hash_equality(filter, "hash")
            {
                let number = self
                    .client
                    .numbers(vec![hash])
                    .map_err(|failure| failure.into_error().context("blocks"))?
                    .pop()
                    .expect("one answer for the requested hash");
                blocks = match number {
                    Some(number) => blocks.within(&(number..=number)),
                    None => BlockSet::default(),
                };
            }
        }
        timed(&self.client, blocks, filters)
    }

    fn execute(
        &self,
        context: Arc<TaskContext>,
        metrics: &ExecutionPlanMetricsSet,
        predicate: Option<Arc<Predicate>>,
        pruning: Pruning,
    ) -> SendableRecordBatchStream {
        let counters = ["header_bytes_fetched", "header_payloads_read", "header_logical_decodes"]
            .map(|name| MetricBuilder::new(metrics).counter(name, 0));
        let mut source = self.clone();
        let batch_size = context.session_config().batch_size();
        let control = context.session_config().get_extension::<StatementControl>();
        table::stream(Arc::clone(&self.schema), Arc::clone(&context), move || {
            source.blocks = pruning.blocks(source.blocks, &source.schema)?;
            let filter_columns: Vec<_> = BlocksColumn::filtered(predicate.as_deref()).collect();
            let width = source
                .columns
                .iter()
                .chain(&filter_columns)
                .map(|column| column.width())
                .sum::<usize>();
            let step = batch_size.min(table::BATCH_BYTES / width.max(1));
            let mut from = source.client.open().lowest.unwrap_or(1);
            if source.columns.contains(&BlocksColumn::Timestamp)
                || filter_columns.contains(&BlocksColumn::Timestamp)
            {
                from = from.max(time::from(&source.client)?);
            }
            // Only headers are read by file.
            let file_blocks = if source
                .columns
                .iter()
                .chain(&filter_columns)
                .any(|column| matches!(column, BlocksColumn::Hash(_) | BlocksColumn::Header))
            {
                source.client.open().blocks_per_file
            } else {
                u32::MAX
            };
            let mut remaining = source.blocks.clone();
            let mut limit = source.limit;
            let mut condition = predicate.map(|predicate| (predicate, Charge::default()));
            let mut captured = None;
            Ok(core::iter::from_fn(move || {
                let left = limit.unwrap_or(usize::MAX);
                if left == 0 {
                    return None;
                }
                let (file, blocks) =
                    source.next_batch(&mut remaining, file_blocks, step.min(left), from)?;
                let mut input = Headers {
                    context: &context,
                    file: &file,
                    source: &mut captured,
                    counters: &counters,
                    control: control.as_deref(),
                    held: Vec::new(),
                };
                let batch = source.filtered(&blocks, &filter_columns, &mut condition, &mut input);
                table::delivered(&mut limit, batch.map(Some))
            }))
        })
    }

    fn filtered(
        &self,
        blocks: &BlockSet,
        columns: &[BlocksColumn],
        condition: &mut Option<(Arc<Predicate>, Charge)>,
        input: &mut Headers<'_>,
    ) -> Result<RecordBatch> {
        if self.columns.contains(&BlocksColumn::Timestamp)
            || columns.contains(&BlocksColumn::Timestamp)
        {
            time::require_from(&self.client, &blocks.hull(), &self.blocks.hull())?;
        }
        self.require(&blocks.hull())?;
        let mut rows = Vec::new();
        let mut window;
        let selected = if let Some((predicate, scratch)) = condition {
            window = scratch.split(0);
            window.reserve(&mut rows, blocks.count()).map_err(crate::error::external("blocks"))?;
            rows.extend(blocks.numbers(self.direction()));
            let batch = self.batch(blocks, columns, &predicate.schema, None, input)?;
            predicate.retain(&batch, &mut rows, &mut window)?;
            Some(rows.as_slice())
        } else {
            None
        };
        self.batch(blocks, &self.columns, &self.schema, selected, input)
    }

    const fn direction(&self) -> import::Direction {
        if self.reverse { import::Direction::Reverse } else { import::Direction::Forward }
    }

    fn kept(&self, range: &RangeInclusive<u32>) -> bool {
        *range.end() == 0
            || self.client.open().lowest.is_some_and(|from| (*range.start()).max(1) >= from)
    }

    /// The next blocks in reading order, and the range of the blocks still to read of their file
    /// of `width` blocks.
    fn next_batch(
        &self,
        remaining: &mut BlockSet,
        width: u32,
        step: usize,
        from: u32,
    ) -> Option<(RangeInclusive<u32>, BlockSet)> {
        let direction = self.direction();
        let at = remaining.first(direction)?;
        let mut first = at / width * width;
        let mut last = first.saturating_add(width - 1);
        if self.reverse && from <= at && from > 1 {
            first = first.max(from);
        } else if !self.reverse && at == 0 && from > 1 {
            last = 0;
        }
        let file = remaining.within(&(first..=last)).hull();
        let batch = remaining.take(step, &(first..=last), direction);
        Some((file, batch))
    }

    fn require(&self, range: &RangeInclusive<u32>) -> Result<()> {
        if !self.kept(range) {
            let name = &self.name;
            let head = self.client.open().head.number;
            if let Some(from) = self.client.open().lowest
                && from <= head
            {
                let message = format!("{name}: this node keeps blocks {from} to {head}.");
                return Err(crate::error::converted(crate::error::SqlError::BlockNotKept(
                    message.into_boxed_str(),
                )));
            }
            return Err(crate::error::external("blocks")(StoreError::MissingHeader {
                block: if self.reverse { *range.end() } else { *range.start() },
            }));
        }
        Ok(())
    }

    fn batch(
        &self,
        blocks: &BlockSet,
        fields: &[BlocksColumn],
        schema: &SchemaRef,
        selected: Option<&[u32]>,
        input: &mut Headers<'_>,
    ) -> Result<RecordBatch> {
        let numbers = match selected {
            Some(values) => Either::Left(values.iter().copied()),
            None => Either::Right(blocks.numbers(self.direction())),
        };
        let rows = match selected {
            Some(values) => values.len(),
            None => blocks.count(),
        };
        let mut hashes = Vec::new();
        let mut headers = None;
        for &column in fields {
            if column == BlocksColumn::Header {
                headers = Some((BinaryBuilder::with_capacity(rows, 0), Charge::default()));
            } else if let BlocksColumn::Hash(hash) = column {
                hashes.push((hash, FixedSizeBinaryBuilder::with_capacity(rows, HASH_WIDTH)));
            }
        }
        if !hashes.is_empty() || headers.is_some() {
            self.read_headers(blocks, selected, input, &mut hashes, headers.as_mut())?;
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
                BlocksColumn::Timestamp => time::gather(
                    &self.client,
                    rows,
                    numbers.clone().map(Some),
                    &mut Charge::default(),
                )?,
                BlocksColumn::Hash(_) => {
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
        blocks: &BlockSet,
        selected: Option<&[u32]>,
        input: &mut Headers<'_>,
        hashes: &mut [(HashColumn, FixedSizeBinaryBuilder)],
        mut headers: Option<&mut (BinaryBuilder, Charge)>,
    ) -> Result<()> {
        let ranges = match selected {
            None => Either::Left(blocks.read(self.direction())),
            Some([]) => return Ok(()),
            Some(rows) => Either::Right(
                rows.chunk_by(|left, right| left.abs_diff(*right) == 1).map(group_span),
            ),
        };
        let saved = !input.held.is_empty();
        if !saved {
            self.fetch(input, ranges.clone().collect())?;
        }
        let mut read = blocks.numbers(self.direction());
        let mut held = input.held.iter();
        for span in ranges {
            let mut previous = None;
            for required in set::numbers(span.clone(), self.direction()) {
                let skipped =
                    if saved { read.position(|block| block == required) } else { Some(0) };
                let Some(encoded) = skipped.and_then(|skipped| held.nth(skipped)) else {
                    return Err(missing(required));
                };
                let row = Header::decode(&mut encoded.as_slice())
                    .map_err(crate::error::external("block"))?;
                if row.number.0 != required {
                    return Err(missing(required));
                }
                if let Some((builder, charge)) = &mut headers {
                    program::bytes::append(builder, encoded, charge)
                        .map_err(crate::error::external("block"))?;
                }
                for (column, builder) in &mut *hashes {
                    self.append_hash(*column, builder, &row, encoded, &span, previous.as_ref())?;
                }
                previous = Some(row.parent_hash);
            }
        }
        Ok(())
    }

    fn fetch(&self, input: &mut Headers<'_>, ranges: Vec<RangeInclusive<u32>>) -> Result<()> {
        if input.source.as_ref().is_none_or(|(_, file)| {
            !file.contains(input.file.start()) || !file.contains(input.file.end())
        }) {
            *input.source = None;
            let request = import::Requested {
                entries: std::collections::BTreeSet::new(),
                blocks: input.file.clone(),
            };
            crate::probe::reach(crate::probe::Site::BeforeHistory {
                config: input.context.session_config(),
            });
            let id = self
                .client
                .history(vec![request])
                .map_err(|failure| failure.into_error().context("tables"))?;
            *input.source = Some((
                history::Capture { client: Arc::clone(&self.client), id },
                input.file.clone(),
            ));
        }
        let (capture, _) = input.source.as_ref().expect("the file has captured its headers");
        if let Some(control) = input.control {
            for range in &ranges {
                control.record_range(range.clone());
            }
        }
        let (rows, (requested, payloads, decodes)) = self
            .client
            .headers(capture.id, ranges, self.direction())
            .map_err(|failure| failure.into_error().context("block"))?;
        input.record(&[requested, payloads, decodes]);
        input.held = rows;
        Ok(())
    }

    fn append_hash(
        &self,
        column: HashColumn,
        builder: &mut FixedSizeBinaryBuilder,
        row: &Header,
        encoded: &[u8],
        range: &RangeInclusive<u32>,
        previous: Option<&H256>,
    ) -> Result<()> {
        let required = row.number.0;
        match column {
            HashColumn::Block => {
                // Each child supplies its parent's hash. Only the newest row needs hashing.
                if !self.reverse && required != *range.start() {
                    builder.append_value(row.parent_hash.as_bytes())?;
                }
                if required == *range.end() {
                    builder.append_value(sp_core::hashing::blake2_256(encoded))?;
                } else if self.reverse {
                    builder.append_value(previous.expect("the child was read first").as_bytes())?;
                }
            }
            HashColumn::Parent => builder.append_value(row.parent_hash.as_bytes())?,
            HashColumn::StateRoot => builder.append_value(row.state_root.as_bytes())?,
            HashColumn::ExtrinsicsRoot => builder.append_value(row.extrinsics_root.as_bytes())?,
        }

        Ok(())
    }
}

fn group_span(group: &[u32]) -> RangeInclusive<u32> {
    let first = *group.first().expect("a group is nonempty");
    let last = *group.last().expect("a group is nonempty");
    first.min(last)..=first.max(last)
}

fn missing(block: u32) -> DataFusionError {
    crate::error::external("block")(StoreError::MissingHeader { block })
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
