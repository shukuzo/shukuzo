//! `table_versions`: one storage key as it stood at each block a join names.
//!
//! The relation has the rows of a read at one block for every block, and `version`, the block
//! read. No statement reads every block, so a join on `version` names the blocks: the side the
//! join collects first records the values of its key, and the relation reads those blocks alone.

use crate::tables::Statement;
use crate::{arguments, history, session, status, storage, table};
use arrow::array::{ArrayRef, AsArray as _, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, UInt64Type};
use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll, ready};
use datafusion::catalog::view::ViewTable;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult as _, TreeNode as _, TreeNodeRecursion,
};
use datafusion::common::{DataFusionError, JoinType, Result, ScalarValue, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::{Expr, LogicalPlanBuilder, TableType};
use datafusion::physical_expr::expressions::{CastExpr, Column};
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};
use datafusion::physical_plan::metrics::{
    Count, ExecutionPlanMetricsSet, MetricBuilder, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream, replace_children_if_necessary,
};
use futures::{Stream, StreamExt as _};
use shukuzo_kernel::limits::Depth;
use std::collections::BTreeSet;
use std::sync::Arc;

/// One storage name at every block through the session's: what reads the statement's key under
/// each declaration of the name.
struct Source {
    name: TableReference,
    last: u32,
    declared: storage::Declared,
    slots: history::Slots,
    /// Each declaration that has a key equal to the statement's, with that key.
    keyed: Vec<(Arc<storage::Declaration>, Vec<u8>)>,
    /// The columns every declaration's rows are read in.
    aligned: Arc<storage::Aligned>,
    /// The columns of a read at one block, then `version`.
    schema: SchemaRef,
}

impl Source {
    /// The rows of the key at `block` in the columns `row`; none where the block's runtime
    /// declares no such name or key.
    fn read(
        &self,
        block: u32,
        row: &Vec<usize>,
        context: &Arc<TaskContext>,
    ) -> Result<Option<SendableRecordBatchStream>> {
        if block < self.aligned.compatible_from()
            && let Some(error) = self.aligned.incompatibility()
        {
            return Err(error);
        }
        let mut charge = shukuzo_core::memory::Charge::default();
        let Some(declared) = self.declared.at(&self.name, block, &mut charge)? else {
            return Ok(None);
        };
        let keyed = self.keyed.iter().find(|(owner, _)| Arc::ptr_eq(owner, &declared));
        let Some((_, key)) = keyed else { return Ok(None) };
        let plan = self.slots.at(&declared, key, &self.aligned, block, Some(row), context)?;
        Ok(Some(plan.execute(0, Arc::clone(context))?))
    }
}

/// The relation of `name` at every block, for the key that `keys` complete.
pub(crate) fn table(
    statement: &Statement,
    name: &TableReference,
    declared: storage::Declared,
    chain: &[Arc<storage::Declaration>],
    keys: &[(usize, ScalarValue)],
    columns: &arguments::Columns,
) -> Result<ViewTable> {
    let last = statement.tables.head.header().number;
    let aligned = storage::chain_shape(statement, name, last, chain, columns)?;
    let compatible_from = aligned.compatible_from();
    let mut keyed = Vec::with_capacity(chain.len());
    for owner in chain.iter().filter(|owner| owner.first >= compatible_from) {
        let parts = owner.hasher_count();
        let key = match storage::lookup(statement, name, owner, keys, storage::KeyScope::Exact)? {
            storage::Lookup::Key(suffix) => history::slot(&owner.entry, &suffix),
            storage::Lookup::Scan if parts == 0 => history::slot(&owner.entry, &[]),
            storage::Lookup::Missing => continue,
            storage::Lookup::Scan => {
                return Err(DataFusionError::Plan(format!(
                    "table_versions reads one key at each block: give each of the {parts} key parts of {name} a value, key_0 = ... first"
                )));
            }
        };
        keyed.push((Arc::clone(owner), key));
    }
    let slots = history::Slots::new(statement, &aligned);
    let point = table::views(&aligned.fields());
    let mut fields: Vec<_> = point.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("version", DataType::UInt32, false)));
    let schema = Arc::new(Schema::new_with_metadata(fields, point.metadata().clone()));
    let entries = chain.iter().map(|owner| owner.entry.clone()).collect();
    let source =
        Arc::new(Source { name: name.clone(), last, declared, slots, keyed, aligned, schema });
    let provider = provider_as_source(Arc::new(Table(source)));
    let plan = LogicalPlanBuilder::scan("table_versions", provider, None)?.build()?;
    status::table(statement, plan, Some(entries), 0..=last)
}

struct Table(Arc<Source>);

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Table").field(&self.0.name).finish()
    }
}

#[tonic::async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let version = self.0.schema.fields().len().saturating_sub(1);
        let columns = match projection {
            Some(columns) => columns.clone(),
            None => (0..=version).collect(),
        };
        let schema = Arc::new(self.0.schema.project(&columns)?);
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Arc::new(Leaf {
            source: Arc::clone(&self.0),
            row: columns.iter().copied().filter(|&column| column != version).collect(),
            version: columns.iter().position(|&column| column == version),
            blocks: None,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }))
    }
}

/// The blocks the driving side of a join names, ascending, published when that side has ended,
/// with the memory they hold.
#[derive(Debug, Default)]
struct Record(parking_lot::Mutex<Option<(Vec<u64>, MemoryReservation)>>);

/// The read of the key at each block of a record.
struct Leaf {
    source: Arc<Source>,
    /// The columns of a read at one block that the output has, in its order.
    row: Vec<usize>,
    /// Where the output has `version`.
    version: Option<usize>,
    /// The blocks to read; none until a join names them.
    blocks: Option<Arc<Record>>,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl Leaf {
    /// The refusal of a statement in which no join names this relation's blocks.
    fn refusal(&self) -> DataFusionError {
        let name = &self.source.name;
        DataFusionError::Plan(format!(
            "table_versions reads the blocks that a join on its version column names, as in `blocks b JOIN table_versions('{name}') v ON v.version = b.number`; this statement names none (one block is {name} VERSION AS OF)"
        ))
    }
}

impl fmt::Debug for Leaf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Versions").field("name", &self.source.name).finish_non_exhaustive()
    }
}

impl DisplayAs for Leaf {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Versions: {}", self.source.name)
    }
}

impl ExecutionPlan for Leaf {
    fn name(&self) -> &str {
        "Versions"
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
            return Err(DataFusionError::Internal(String::from("Versions has no inputs")));
        }
        Ok(self)
    }
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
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
        let (Some(record), 0) = (&self.blocks, partition) else {
            return Err(DataFusionError::Internal(String::from(
                "Versions reads one partition of the blocks a join recorded",
            )));
        };
        let reading = Reading {
            source: Arc::clone(&self.source),
            row: self.row.clone(),
            version: self.version,
            schema: self.schema(),
            record: Arc::clone(record),
            context,
            blocks: None,
            current: None,
            read: MetricBuilder::new(&self.metrics).counter("blocks_read", 0),
        };
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), reading)))
    }
}

/// The rows of a leaf: one read after another, in block order.
struct Reading {
    source: Arc<Source>,
    row: Vec<usize>,
    version: Option<usize>,
    schema: SchemaRef,
    record: Arc<Record>,
    context: Arc<TaskContext>,
    /// The recorded blocks still to read with the memory that holds them, taken at the first
    /// poll: the join polls this side when the side that names the blocks has ended.
    blocks: Option<(std::vec::IntoIter<u64>, MemoryReservation)>,
    /// The block being read and its rows.
    current: Option<(u32, SendableRecordBatchStream)>,
    read: Count,
}

impl Reading {
    /// Opens the read of the next recorded block; false when none is left.
    fn advance(&mut self) -> Result<bool> {
        if self.blocks.is_none() {
            let recorded = self.record.0.lock().take();
            let Some((blocks, memory)) = recorded else {
                return Err(DataFusionError::Internal(String::from(
                    "Versions was read before the join recorded its blocks",
                )));
            };
            if let Some(&block) = blocks.last()
                && block > u64::from(self.source.last)
            {
                return Err(DataFusionError::Plan(format!(
                    "{} requested block {block} above session block {}",
                    self.source.name, self.source.last
                )));
            }
            self.blocks = Some((blocks.into_iter(), memory));
        }
        let Some(block) = self.blocks.as_mut().and_then(|(blocks, _)| blocks.next()) else {
            return Ok(false);
        };
        let block = u32::try_from(block).expect("a recorded block is at most the session's");
        let rows = self.source.read(block, &self.row, &self.context)?;
        self.current = rows.map(|rows| (block, rows));
        self.read.add(1);
        Ok(true)
    }

    /// `batch`, the rows read at `block`, with `version`.
    fn versioned(&self, block: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let columns = match self.version {
            Some(position) => {
                let Some((before, after)) = batch.columns().split_at_checked(position) else {
                    return Err(DataFusionError::Internal(String::from(
                        "a read has the columns that precede version",
                    )));
                };
                let version: ArrayRef = Arc::new(UInt32Array::from_value(block, batch.num_rows()));
                [before, &[version], after].concat()
            }
            None => Vec::from(batch.columns()),
        };
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        Ok(RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &rows)?)
    }
}

impl Stream for Reading {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let reading = &mut *self;
        loop {
            if let Some((block, rows)) = &mut reading.current {
                let at = *block;
                match ready!(rows.poll_next_unpin(cx)) {
                    Some(Ok(batch)) => return Poll::Ready(Some(reading.versioned(at, &batch))),
                    Some(Err(error)) => return Poll::Ready(Some(Err(error))),
                    None => reading.current = None,
                }
            }
            match reading.advance() {
                Ok(true) => {}
                Ok(false) => return Poll::Ready(None),
                Err(error) => return Poll::Ready(Some(Err(error))),
            }
        }
    }
}

/// What one recorded block holds: its share of the ordered set and its place in the record.
const RECORDED_BYTES: usize = 4 * size_of::<u64>();

/// Passes the rows of the side a join collects first, and records the blocks its key names.
#[derive(Debug)]
struct Recorder {
    input: Arc<dyn ExecutionPlan>,
    key: Arc<dyn PhysicalExpr>,
    record: Arc<Record>,
}

impl DisplayAs for Recorder {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "VersionBlocks: {}", self.key)
    }
}

impl ExecutionPlan for Recorder {
    fn name(&self) -> &str {
        "VersionBlocks"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn required_input_distribution(&self) -> Vec<Distribution> {
        vec![Distribution::SinglePartition]
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn with_new_children(
        // plainstyle-allow(receiver-type): DataFusion's `ExecutionPlan` declares this method with an `Arc<Self>` receiver.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Ok([input]) = <[_; 1]>::try_from(children) else {
            return Err(DataFusionError::Internal(String::from("VersionBlocks has one input")));
        };
        Ok(Arc::new(Self { input, key: Arc::clone(&self.key), record: Arc::clone(&self.record) }))
    }
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        f(&self.key)
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let memory = MemoryConsumer::new("table_versions blocks").register(context.memory_pool());
        Ok(Box::pin(Recording {
            input: self.input.execute(partition, context)?,
            key: Arc::clone(&self.key),
            seen: BTreeSet::new(),
            memory: Some(memory),
            record: Arc::clone(&self.record),
        }))
    }
}

/// The rows of a recorder, which publishes the record when they end.
struct Recording {
    input: SendableRecordBatchStream,
    key: Arc<dyn PhysicalExpr>,
    seen: BTreeSet<u64>,
    /// The memory of `seen`, which the record takes with the blocks.
    memory: Option<MemoryReservation>,
    record: Arc<Record>,
}

impl Recording {
    /// Records the blocks the key names in `batch`. A value that is no block number names none:
    /// it equals no `version`.
    fn note(&mut self, batch: &RecordBatch) -> Result<()> {
        let values = self.key.evaluate(batch)?.into_array(batch.num_rows())?;
        let blocks = arrow::compute::cast(&values, &DataType::UInt64)?;
        for block in blocks.as_primitive::<UInt64Type>().iter().flatten() {
            if self.seen.insert(block)
                && let Some(memory) = &self.memory
            {
                memory.try_grow(RECORDED_BYTES)?;
            }
        }
        Ok(())
    }
}

impl Stream for Recording {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = ready!(self.input.poll_next_unpin(cx));
        Poll::Ready(match polled {
            Some(Ok(batch)) => Some(self.note(&batch).map(|()| batch)),
            Some(Err(error)) => Some(Err(error)),
            None => {
                if let Some(memory) = self.memory.take() {
                    let blocks = core::mem::take(&mut self.seen).into_iter().collect();
                    *self.record.0.lock() = Some((blocks, memory));
                }
                None
            }
        })
    }
}

impl RecordBatchStream for Recording {
    fn schema(&self) -> SchemaRef {
        self.input.schema()
    }
}

/// Gives each `table_versions` relation the blocks of the join that names them: the relation
/// becomes the side the join probes, and the side it collects first records its key.
#[derive(Debug)]
pub(crate) struct Bind;

impl PhysicalOptimizerRule for Bind {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if unnamed(&plan).is_none() {
            return Ok(plan);
        }
        let joined = plan.transform_up(named).data()?;
        match unnamed(&joined) {
            Some(leaf) => Err(leaf.refusal()),
            None => Ok(joined),
        }
    }

    fn name(&self) -> &str {
        "table_versions"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The first leaf of `plan` whose blocks no join names.
fn unnamed(plan: &Arc<dyn ExecutionPlan>) -> Option<&Leaf> {
    match plan.downcast_ref::<Leaf>() {
        Some(leaf) => Some(leaf).filter(|leaf| leaf.blocks.is_none()),
        None => plan.children().into_iter().find_map(unnamed),
    }
}

/// `plan` with its `table_versions` side bound to the blocks of its other side, where `plan` is
/// a join on `version` that collects one side whole. The join probes the relation: where it
/// would collect it, its sides are swapped.
fn named(plan: Arc<dyn ExecutionPlan>) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    let Some(join) = plan.downcast_ref::<HashJoinExec>() else {
        return Ok(Transformed::no(plan));
    };
    if *join.partition_mode() != PartitionMode::CollectLeft || join.null_aware {
        return Ok(Transformed::no(plan));
    }
    let joined = match probed(join)? {
        Some(joined) => Some(joined),
        None => swapped(&join.swap_inputs(PartitionMode::CollectLeft)?)?,
    };
    Ok(match joined {
        Some(joined) => Transformed::yes(joined),
        None => Transformed::no(plan),
    })
}

/// `plan`, a swapped join or the projection that restores its column order, with the join bound.
fn swapped(plan: &Arc<dyn ExecutionPlan>) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return probed(join);
    }
    let children = plan.children();
    let [child] = children.as_slice() else { return Ok(None) };
    let Some(join) = child.downcast_ref::<HashJoinExec>() else { return Ok(None) };
    match probed(join)? {
        Some(join) => Ok(Some(replace_children_if_necessary(Arc::clone(plan), vec![join])?)),
        None => Ok(None),
    }
}

/// Whether a join of `kind` emits no row of its probe side without a partner on the side it
/// collects, so that the collected side names every block the probe side must read.
const fn names_all(kind: JoinType) -> bool {
    matches!(
        kind,
        JoinType::Inner
            | JoinType::Left
            | JoinType::LeftSemi
            | JoinType::LeftAnti
            | JoinType::LeftMark
            | JoinType::RightSemi
    )
}

/// `join` with its probe side bound to the blocks its collected side names, where the probe
/// side is an unbound `table_versions` joined on `version`.
fn probed(join: &HashJoinExec) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if !names_all(*join.join_type()) {
        return Ok(None);
    }
    let record = Arc::new(Record::default());
    for (naming, driven) in join.on() {
        let Some(column) = version(driven, session::STATEMENT) else { continue };
        let Some(right) = bound(join.right(), column, &record, session::STATEMENT)? else {
            continue;
        };
        let left: Arc<dyn ExecutionPlan> =
            Arc::new(Recorder { input: Arc::clone(join.left()), key: Arc::clone(naming), record });
        return Ok(Some(join.builder().with_new_children(vec![left, right])?.build_exec()?));
    }
    Ok(None)
}

/// `plan` with its leaf reading `record`, where `column` of `plan` is the `version` of an
/// unbound leaf below row-wise nodes.
fn bound(
    plan: &Arc<dyn ExecutionPlan>,
    column: usize,
    record: &Arc<Record>,
    depth: Depth,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(deeper) = depth.descend() else { return Ok(None) };
    if let Some(leaf) = plan.downcast_ref::<Leaf>() {
        if leaf.blocks.is_some() || leaf.version != Some(column) {
            return Ok(None);
        }
        return Ok(Some(Arc::new(Leaf {
            source: Arc::clone(&leaf.source),
            row: leaf.row.clone(),
            version: leaf.version,
            blocks: Some(Arc::clone(record)),
            properties: Arc::clone(&leaf.properties),
            metrics: ExecutionPlanMetricsSet::new(),
        })));
    }
    let (input, below) = if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let below = match filter.projection() {
            Some(kept) => kept.get(column).copied(),
            None => Some(column),
        };
        (filter.input(), below)
    } else if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let kept = projection.expr().get(column);
        (projection.input(), kept.and_then(|output| version(&output.expr, session::STATEMENT)))
    } else {
        return Ok(None);
    };
    let Some(below) = below else { return Ok(None) };
    match bound(input, below, record, deeper)? {
        Some(child) => Ok(Some(replace_children_if_necessary(Arc::clone(plan), vec![child])?)),
        None => Ok(None),
    }
}

/// The column that `key` reads whole: itself, or the operand of a cast between integers, which
/// loses no block number.
fn version(key: &Arc<dyn PhysicalExpr>, depth: Depth) -> Option<usize> {
    if let Some(cast) = key.downcast_ref::<CastExpr>() {
        let operand = depth.descend()?;
        return if cast.cast_type().is_integer() { version(cast.expr(), operand) } else { None };
    }
    key.downcast_ref::<Column>().map(Column::index)
}
