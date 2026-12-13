use std::sync::Arc;

use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::TryStreamExt as _;

#[cfg(test)]
mod tests;

/// Execution begins on the first poll, so an unused Flight ticket starts no task.
pub(crate) fn stream(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
) -> SendableRecordBatchStream {
    let schema = plan.schema();
    let input = futures::stream::once(async move { execute_stream(plan, context) });
    Box::pin(RecordBatchStreamAdapter::new(schema, input.try_flatten()))
}
