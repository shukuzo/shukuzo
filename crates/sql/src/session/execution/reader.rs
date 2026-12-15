//! The streaming relations whose input is fixed when the table is bound.
use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::SchemaRef;
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, TableType};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::projection::ProjectionExprs;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, PhysicalSortExpr,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::limit::LimitStream;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::streaming::PartitionStream;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, coop,
};

use crate::relation::Fixed;
use crate::session::execution;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Source {
    Keys,
    Fixed(Fixed),
}

impl Source {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Keys => crate::index::NAME,
            Self::Fixed(relation) => relation.name(),
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Reader {
    source: Source,
    blocks: RangeInclusive<u32>,
    input: Arc<dyn PartitionStream>,
    properties: Arc<PlanProperties>,
    fetch: Option<usize>,
    metrics: ExecutionPlanMetricsSet,
}

impl Reader {
    pub(crate) fn new(
        source: Source,
        blocks: RangeInclusive<u32>,
        input: Arc<dyn PartitionStream>,
        fetch: Option<usize>,
    ) -> Self {
        let ordering = if matches!(source, Source::Fixed(Fixed::Runtimes)) {
            Some([PhysicalSortExpr::new(
                Arc::new(Column::new("first_block", 0)),
                SortOptions { descending: false, nulls_first: false },
            )])
        } else {
            None
        };
        let properties = PlanProperties::new(
            EquivalenceProperties::new_with_orderings(Arc::clone(input.schema()), ordering),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            source,
            blocks,
            input,
            properties: Arc::new(properties),
            fetch,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }

    pub(crate) fn describe(&self) -> String {
        let mut description =
            format!("{} {}", self.source.name(), execution::blocks(&self.blocks, None));
        if matches!(self.source, Source::Keys) {
            description.push_str(", index key given");
        }
        description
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

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let mut reader = self.clone();
        reader.fetch = limit;
        reader.metrics = ExecutionPlanMetricsSet::new();
        let plan: Arc<dyn ExecutionPlan> = Arc::new(reader);
        let Some(columns) = projection else { return Ok(plan) };
        let fields = ProjectionExprs::from_indices(columns, &plan.schema());
        Ok(Arc::new(ProjectionExec::try_new(fields.iter().cloned(), plan)?))
    }
}

impl DisplayAs for Reader {
    fn fmt_as(&self, _display: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for Reader {
    fn name(&self) -> &'static str {
        self.source.name()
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
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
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
        reader.fetch = fetch;
        Some(Arc::new(reader))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("{} has one partition", self.name())));
        }
        let stream = coop::make_cooperative(self.input.execute(context));
        let Some(fetch) = self.fetch else { return Ok(stream) };
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        Ok(Box::pin(LimitStream::new(stream, 0, Some(fetch), metrics)))
    }
}
