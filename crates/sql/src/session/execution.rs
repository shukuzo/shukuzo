use std::sync::Arc;

use datafusion::common::DataFusionError;
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::TryStreamExt as _;

#[cfg(test)]
mod tests;

/// Optimizes and builds the physical plan for both schema and stream entry points, preserving the
/// real child before any `EXPLAIN` stringification.
pub(crate) async fn physical_plan(
    state: &mut SessionState,
    plan: &LogicalPlan,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    // reason: without the statement's options DataFusion gives each function expression default
    // options of its own, and every comparison of two such expressions renders both in full.
    let options = Arc::clone(state.config_options());
    state.execution_props_mut().config_options = Some(options);
    let optimized = state.optimize(plan)?;
    state.query_planner().create_physical_plan(&optimized, state).await
}

/// Execution begins on the first poll, so an unused Flight ticket starts no task.
pub(crate) fn stream(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> SendableRecordBatchStream {
    let schema = plan.schema();
    let input = futures::stream::once(async move { execute_stream(plan, context) });
    Box::pin(RecordBatchStreamAdapter::new(schema, input.try_flatten()))
}
