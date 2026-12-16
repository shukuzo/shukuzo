use core::fmt::Write as _;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{RecordBatch, StringBuilder};
use arrow::datatypes::SchemaRef;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{JoinSide, Result};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::functions_aggregate::array_agg::ArrayAgg;
use datafusion::functions_aggregate::median::Median;
use datafusion::functions_aggregate::percentile_cont::PercentileCont;
use datafusion::functions_aggregate::string_agg::StringAgg;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateOutputMode};
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PiecewiseMergeJoinExec, SortMergeJoinExec,
    SymmetricHashJoinExec,
};
use datafusion::physical_plan::recursive_query::RecursiveQueryExec;
use datafusion::physical_plan::sorts::partial_sort::PartialSortExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::windows::WindowAggExec;
use datafusion::physical_plan::{self, ExecutionPlan, InputOrderMode};
use futures::{Stream, TryStreamExt as _, stream};

use crate::session::pool::Cost;

pub(crate) mod reader;
#[cfg(test)]
mod tests;

/// Optimizes and builds the physical plan for both schema and stream entry points, preserving the
/// real child before any `EXPLAIN` stringification.
pub(crate) async fn physical_plan(state: &SessionState, plan: &LogicalPlan) -> Result<Plan> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only EXPLAIN and ANALYZE have a child to plan in place of the statement"
    )]
    let child = match plan {
        LogicalPlan::Explain(explain) => explain.plan.as_ref(),
        LogicalPlan::Analyze(analyze) => analyze.input.as_ref(),
        _ => plan,
    };
    let optimized = state.optimize(child)?;
    let physical = state.query_planner().create_physical_plan(&optimized, state).await?;
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only EXPLAIN and ANALYZE report the operations"
    )]
    Ok(match plan {
        LogicalPlan::Explain(_) => {
            Plan::Explain(Report::try_new(&physical)?.batch(LogicalPlan::explain_schema(), None)?)
        }
        LogicalPlan::Analyze(_) => {
            let report = Report::try_new(&physical)?;
            Plan::Analyze { plan: physical, report }
        }
        _ => Plan::Query(physical),
    })
}

pub(crate) enum Plan {
    Query(Arc<dyn ExecutionPlan>),
    Explain(RecordBatch),
    Analyze { plan: Arc<dyn ExecutionPlan>, report: Report },
}

impl Plan {
    pub(crate) fn schema(&self) -> SchemaRef {
        match self {
            Self::Query(plan) => plan.schema(),
            Self::Explain(_) | Self::Analyze { plan: _, report: _ } => {
                LogicalPlan::explain_schema()
            }
        }
    }

    /// Execution begins on the first poll, so an unused Flight ticket starts no task.
    pub(crate) fn stream(
        self,
        context: Arc<TaskContext>,
    ) -> (SendableRecordBatchStream, Option<Report>) {
        let (plan, report) = match self {
            Self::Query(plan) => (plan, None),
            Self::Analyze { plan, report } => (plan, Some(report)),
            Self::Explain(batch) => {
                let schema = batch.schema();
                let rows = stream::once(core::future::ready(Ok(batch)));
                return (Box::pin(RecordBatchStreamAdapter::new(schema, rows)), None);
            }
        };
        let schema = plan.schema();
        let input = stream::once(async move { physical_plan::execute_stream(plan, context) });
        (Box::pin(RecordBatchStreamAdapter::new(schema, input.try_flatten())), report)
    }
}

/// The planned reads, then the steps whose retained rows grow with their input.
pub(crate) struct Report {
    reads: Vec<String>,
    holds: Vec<&'static str>,
}

impl Report {
    /// Finish and release the same charged output a query would send before measuring it.
    pub(crate) async fn analyze<S: Stream<Item = Result<RecordBatch>>, F: FnOnce() -> Cost>(
        self,
        rows: S,
        schema: SchemaRef,
        measure: F,
    ) -> Result<RecordBatch> {
        rows.try_for_each(|_| core::future::ready(Ok(()))).await?;
        self.batch(schema, Some(&measure()))
    }

    fn try_new(plan: &Arc<dyn ExecutionPlan>) -> Result<Self> {
        let mut reads = Vec::new();
        let mut holds = Vec::new();
        let _ = plan.apply(|node| {
            if let Some(scan) = node.downcast_ref::<crate::block::Scan>() {
                reads.extend(scan.describe());
            } else if let Some(scan) = node.downcast_ref::<crate::history::Scan>() {
                reads.extend(scan.describe()?);
            } else if let Some(scan) = node.downcast_ref::<crate::events::EventsScan>() {
                reads.push(scan.describe()?);
            } else if let Some(filter) = node.downcast_ref::<physical_plan::filter::FilterExec>()
                && filters_events(filter.input().as_ref())
            {
                let condition = datafusion::physical_expr_common::physical_expr::fmt_sql(
                    filter.predicate().as_ref(),
                );
                reads.push(format!("filter above events WHERE {condition}"));
            } else if let Some(source) = node.downcast_ref::<reader::Reader>() {
                reads.push(source.describe());
            } else {
                holds.extend(holder(node.as_ref()));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if holds.is_empty() {
            holds.push("nothing");
        }
        Ok(Self { reads, holds })
    }

    fn batch(self, schema: SchemaRef, cost: Option<&Cost>) -> Result<RecordBatch> {
        let mut action = StringBuilder::new();
        let mut detail = StringBuilder::new();
        for read in self.reads {
            action.append_value("reads");
            detail.append_value(read);
        }
        for held in self.holds {
            action.append_value("holds");
            detail.append_value(held);
        }
        if let Some(cost) = cost {
            action.append_value("cost");
            detail.append_value(format!("{cost}"));
        }
        Ok(RecordBatch::try_new(
            schema,
            vec![Arc::new(action.finish()), Arc::new(detail.finish())],
        )?)
    }
}

/// A reader's selected range, with the runtime count when the reader holds it.
pub(crate) fn blocks(range: &RangeInclusive<u32>, runtimes: Option<usize>) -> String {
    spans(core::iter::once(range.clone()), runtimes)
}

pub(crate) fn spans<I: Iterator<Item = RangeInclusive<u32>> + Clone>(
    ranges: I,
    runtimes: Option<usize>,
) -> String {
    let count = ranges
        .clone()
        .map(|range| u64::from(*range.end()) + 1 - u64::from(*range.start()))
        .sum::<u64>();
    let mut detail = String::from(if count == 1 { "block " } else { "blocks " });
    for (index, range) in ranges.enumerate() {
        let first = range.start();
        let last = range.end();
        if index > 0 {
            detail.push_str(", ");
        }
        write!(detail, "{first}").expect("writing to a string succeeds");
        if first != last {
            write!(detail, " to {last}").expect("writing to a string succeeds");
        }
    }
    if count == 1 {
        detail.push_str(" (1 block");
    } else {
        write!(detail, " ({count} blocks").expect("writing to a string succeeds");
    }
    match runtimes {
        Some(1) => detail.push_str(", 1 runtime"),
        Some(total) => write!(detail, ", {total} runtimes").expect("writing to a string succeeds"),
        None => {}
    }
    detail.push(')');
    detail
}

fn filters_events(mut input: &dyn ExecutionPlan) -> bool {
    // Bound: every step descends through one pass-through operator.
    loop {
        if let Some(projection) = input.downcast_ref::<physical_plan::projection::ProjectionExec>()
        {
            input = projection.input().as_ref();
        } else if let Some(cooperative) =
            input.downcast_ref::<physical_plan::coop::CooperativeExec>()
        {
            input = cooperative.input().as_ref();
        } else {
            return input.is::<crate::events::EventsScan>();
        }
    }
}

fn holder(node: &dyn ExecutionPlan) -> Option<&'static str> {
    if let Some(sort) = node.downcast_ref::<SortExec>() {
        return if sort.fetch().is_none() { Some("all input for ORDER BY") } else { None };
    }
    if let Some(sort) = node.downcast_ref::<PartialSortExec>() {
        return if sort.fetch().is_none() { Some("each ordered group for ORDER BY") } else { None };
    }
    if node.is::<RecursiveQueryExec>() {
        return Some("working rows for WITH RECURSIVE");
    }
    if let Some(aggregate) = node.downcast_ref::<AggregateExec>() {
        return aggregation(aggregate);
    }
    if node.is::<HashJoinExec>()
        || node.is::<NestedLoopJoinExec>()
        || node.is::<PiecewiseMergeJoinExec>()
    {
        return Some("left input to build the JOIN");
    }
    if node.is::<CrossJoinExec>() {
        return Some("left input to build the CROSS JOIN");
    }
    if node.is::<SymmetricHashJoinExec>() {
        return Some("both inputs to the JOIN");
    }
    if let Some(join) = node.downcast_ref::<SortMergeJoinExec>() {
        return Some(if SortMergeJoinExec::probe_side(&join.join_type()) == JoinSide::Left {
            "matching rows from the right JOIN input"
        } else {
            "matching rows from the left JOIN input"
        });
    }
    if node.is::<WindowAggExec>() { Some("window partitions") } else { None }
}

fn aggregation(aggregate: &AggregateExec) -> Option<&'static str> {
    if aggregate.mode().output_mode() == AggregateOutputMode::Partial {
        return None;
    }
    for expr in aggregate.aggr_expr() {
        let function = expr.fun().inner();
        let collects = function.is::<ArrayAgg>() || function.is::<StringAgg>();
        let ranks = function.is::<Median>() || function.is::<PercentileCont>();
        if expr.is_distinct() || collects || ranks {
            return Some("input values for aggregation");
        }
    }
    if aggregate.group_expr().is_empty()
        || aggregate.limit_options().is_some()
        || *aggregate.input_order_mode() == InputOrderMode::Sorted
    {
        return None;
    }
    Some(if aggregate.aggr_expr().is_empty() {
        "one row per group for GROUP BY or DISTINCT"
    } else {
        "one result per group for GROUP BY"
    })
}
