//! The streaming relations whose input is fixed when the table is bound.
use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown, TableType};
use datafusion::physical_expr::{PhysicalExpr, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::SchedulingType;
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SortOrderPushdownResult, coop,
};
use shukuzo_store::import::Direction;

use crate::relation::Fixed;
use crate::session::execution;
use crate::{index, order, runtime};

#[derive(Debug, Clone)]
enum Source {
    Fixed { relation: Fixed, input: Arc<dyn PartitionStream> },
    Keys { input: index::Relation, direction: Direction },
    Runtimes(runtime::Scan),
}

#[derive(Debug, Clone)]
pub(crate) struct Reader {
    source: Source,
    blocks: RangeInclusive<u32>,
    properties: Arc<PlanProperties>,
    fetch: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
}

impl Reader {
    pub(crate) fn new(
        fixed: Fixed,
        blocks: RangeInclusive<u32>,
        input: Arc<dyn PartitionStream>,
        fetch: Option<usize>,
    ) -> Self {
        let properties = order::properties(input.schema(), &[])
            .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            source: Source::Fixed { relation: fixed, input },
            blocks,
            properties: Arc::new(properties),
            fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn keys(input: index::Relation, blocks: RangeInclusive<u32>) -> Self {
        let properties = order::properties(input.schema(), &["block"])
            .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            source: Source::Keys { input, direction: Direction::Forward },
            blocks,
            properties: Arc::new(properties),
            fetch: None,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn runtimes(
        input: runtime::Scan,
        blocks: RangeInclusive<u32>,
        fetch: Option<usize>,
    ) -> Self {
        let properties = order::properties(input.schema(), &["first_block"])
            .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            source: Source::Runtimes(input),
            blocks,
            properties: Arc::new(properties),
            fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn describe(&self) -> Result<String> {
        let mut description = format!("{} {}", self.name(), execution::blocks(&self.blocks));
        if let Source::Keys { input, direction } = &self.source {
            description.push_str(", index key given");
            crate::predicate::describe(
                &mut description,
                *direction,
                self.fetch,
                input.predicate(),
            )?;
        }
        Ok(description)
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
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Source::Keys { input, direction: _ } = &self.source else {
            unreachable!("only keys is bound through the reader as a provider")
        };
        let mut blocks = self.blocks.clone();
        for filter in filters {
            if let Some(selected) = crate::block::narrowed_bounds(filter, "block", blocks.clone()) {
                blocks = selected;
            }
        }
        let input = input.project(state, projection, filters)?;
        if blocks.is_empty() {
            return Ok(Arc::new(datafusion::physical_plan::empty::EmptyExec::new(Arc::clone(
                input.schema(),
            ))));
        }
        let mut reader = Self::keys(input, blocks);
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
            Source::Fixed { relation, input: _ } => relation.name(),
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
            return Err(DataFusionError::Internal(String::from(
                "a streaming reader has no inputs",
            )));
        }
        Ok(self)
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        if let Source::Keys { input, direction: _ } = &self.source
            && let Some(predicate) = input.predicate()
        {
            return f(&predicate.expression);
        }
        Ok(TreeNodeRecursion::Continue)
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

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("{} has one partition", self.name())));
        }
        let stream = match &self.source {
            Source::Fixed { relation: _, input } => coop::make_cooperative(input.execute(context)),
            Source::Runtimes(input) => {
                return Ok(coop::make_cooperative(input.execute(context, self.fetch)));
            }
            Source::Keys { input, direction } => {
                return Ok(coop::make_cooperative(input.execute(
                    context,
                    self.blocks.clone(),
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
