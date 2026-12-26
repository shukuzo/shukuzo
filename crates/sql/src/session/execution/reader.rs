//! The streaming relations whose input is fixed when the table is bound.
use core::fmt;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Result, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation,
};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SortOrderPushdownResult, coop,
};
use shukuzo_store::import::Direction;

use crate::block::set::BlockSet;
use crate::pruning::Pruning;
use crate::relation::Fixed;
use crate::session::execution;
use crate::{block, index, order, runtime};

#[derive(Debug, Clone)]
pub(crate) enum Source {
    Metadata(Arc<dyn PartitionStream>),
    Keys { input: index::Relation, direction: Direction },
    Runtimes(Arc<runtime::Scan>),
}

#[derive(Debug, Clone)]
pub(crate) struct Reader {
    source: Source,
    blocks: BlockSet,
    pruning: Pruning,
    properties: Arc<PlanProperties>,
    fetch: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
}

impl Reader {
    pub(crate) fn new(source: Source, blocks: BlockSet, fetch: Option<usize>) -> Self {
        let properties = match &source {
            Source::Metadata(input) => order::properties(input.schema(), &[]),
            Source::Keys { input, direction: _ } => order::properties(input.schema(), &["block"]),
            Source::Runtimes(input) => order::properties(input.schema(), &["first_block"]),
        };
        Self {
            source,
            blocks,
            pruning: Pruning::default(),
            properties: Arc::new(properties.with_scheduling_type(SchedulingType::Cooperative)),
            fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn keys(input: index::Relation, blocks: BlockSet) -> Self {
        Self::new(Source::Keys { input, direction: Direction::Forward }, blocks, None)
    }

    pub(crate) fn describe(&self) -> Result<Option<String>> {
        let blocks = match &self.source {
            Source::Keys { input, direction: _ } => {
                self.pruning.describe(input.client(), self.blocks.clone(), input.schema())?
            }
            Source::Metadata(_) | Source::Runtimes(_) => Some(execution::blocks(&self.blocks)),
        };
        let Some(blocks) = blocks else { return Ok(None) };
        let mut description = format!("{} {blocks}", self.name());
        if let Source::Keys { input, direction } = &self.source {
            description.push_str(", index key given");
            crate::predicate::describe(
                &mut description,
                *direction,
                self.fetch,
                input.predicate(),
            )?;
        }
        Ok(Some(description))
    }
}

#[tonic::async_trait]
impl TableProvider for Reader {
    fn schema(&self) -> SchemaRef {
        ExecutionPlan::schema(self)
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
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Source::Keys { input, direction: _ } = &self.source else {
            unreachable!("only keys is bound through the reader as a provider")
        };
        let blocks = block::narrow(input.client(), self.blocks.clone(), filters)?;
        let input = input.project(state, projection, filters)?;
        if blocks.is_empty() {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::clone(
                input.schema(),
            ))));
        }
        let span = blocks.hull();
        let mut reader = Self::keys(input.clone(), blocks);
        let order = reader.properties.as_ref().clone();
        reader.properties = Arc::new(block::time::order(order, input.client(), &span)?);
        reader.fetch = order::fetch(self.fetch, limit);
        Ok(Arc::new(reader))
    }
}

impl DisplayAs for Reader {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for Reader {
    fn name(&self) -> &'static str {
        match &self.source {
            Source::Metadata(_) => Fixed::Metadata.name(),
            Source::Keys { input: _, direction: _ } => index::NAME,
            Source::Runtimes(_) => Fixed::Runtimes.name(),
        }
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        // plainstyle-allow(receiver-type): DataFusion declares this receiver as Arc<Self>.
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(crate::error::defect("a streaming reader has no inputs"));
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        let own = match &self.source {
            Source::Keys { input, direction: _ } => input.predicate(),
            Source::Metadata(_) | Source::Runtimes(_) => None,
        };
        self.pruning.visit(own, f)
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
            |name| matches!(name, "block" | "timestamp"),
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

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    fn with_fetch(&self, fetch: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        let mut reader = self.clone();
        reader.fetch = order::fetch(self.fetch, fetch);
        if fetch.is_some() {
            reader.pruning = Pruning::default();
        }
        Some(Arc::new(reader))
    }

    fn try_pushdown_sort(
        &self,
        order: &[PhysicalSortExpr],
    ) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
        let Source::Keys { input, direction: _ } = &self.source else {
            return Ok(SortOrderPushdownResult::Unsupported);
        };
        order::pushdown(self, order, |direction, properties| {
            let mut reader = self.clone();
            reader.source = Source::Keys { input: input.clone(), direction };
            reader.properties = properties;
            Arc::new(reader)
        })
    }

    fn statistics_from_inputs(
        &self,
        _inputs: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let mut statistics = Statistics::new_unknown(&ExecutionPlan::schema(self));
        if let Source::Keys { input: _, direction: _ } = &self.source {
            statistics.num_rows = crate::relation::expected(&self.blocks, None, self.fetch);
        }
        Ok(Arc::new(statistics))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(crate::error::defect(&format!("{} has one partition", self.name())));
        }
        let stream = match &self.source {
            Source::Metadata(input) => coop::make_cooperative(input.execute(context)),
            Source::Runtimes(input) => {
                return Ok(coop::make_cooperative(input.execute(context, self.fetch)));
            }
            Source::Keys { input, direction } => {
                return Ok(coop::make_cooperative(input.execute(
                    context,
                    self.blocks.clone(),
                    self.pruning.clone(),
                    *direction,
                    self.fetch,
                )));
            }
        };
        let Some(fetch) = self.fetch else { return Ok(stream) };
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        Ok(Box::pin(LimitStream::new(stream, 0, Some(fetch), metrics)))
    }
}
