use crate::session::control::StatementControl;
use arrow::array::RecordBatch;
use core::pin::Pin;
use core::task::{Context, Poll};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{ExecutionPlan, execute_stream};
use futures::{Stream, TryStreamExt as _};
use std::sync::Arc;

#[cfg(test)]
mod tests;

/// Admission begins on the first poll, so an unused Flight ticket keeps no execution slot.
pub(crate) fn stream(
    plan: Arc<dyn ExecutionPlan>,
    context: Arc<TaskContext>,
    control: Arc<StatementControl>,
) -> SendableRecordBatchStream {
    let schema = plan.schema();
    let input = futures::stream::once(async move {
        let permit = control.acquire().await?;
        let context = match permit {
            Some(permit) => {
                let config = context.session_config().clone().with_extension(Arc::new(permit));
                let context = Arc::into_inner(context).expect("a new statement owns its context");
                Arc::new(context.with_session_config(config))
            }
            None => context,
        };
        let input = execute_stream(plan, Arc::clone(&context))?;
        Ok::<_, DataFusionError>(Batches { input: Some(input), control, context: Some(context) })
    });
    Box::pin(RecordBatchStreamAdapter::new(schema, input.try_flatten()))
}

/// The execution slot follows the stream and any task the execution context reaches.
struct Batches {
    input: Option<SendableRecordBatchStream>,
    control: Arc<StatementControl>,
    context: Option<Arc<TaskContext>>,
}

impl Stream for Batches {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let outcome = match self.control.check() {
            Err(error) if self.input.is_some() => Poll::Ready(Some(Err(error))),
            Ok(()) => match &mut self.input {
                Some(input) => input.as_mut().poll_next(cx),
                None => Poll::Ready(None),
            },
            Err(_) => Poll::Ready(None),
        };
        if matches!(outcome, Poll::Ready(None | Some(Err(_)))) {
            self.input = None;
            self.context = None;
        }
        outcome
    }
}
