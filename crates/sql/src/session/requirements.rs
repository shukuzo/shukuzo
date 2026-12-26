use std::sync::Arc;

use arrow::compute::SortOptions;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TransformedResult as _, TreeNode as _, TreeNodeRecursion,
};
use datafusion::common::{JoinSide, JoinType, Result};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{PhysicalExprRef, PhysicalSortExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::enforce_distribution::{
    DistributionContext, PlanWithKeyRequirements,
};
use datafusion::physical_optimizer::enforce_sorting::PlanWithCorrespondingSort;
use datafusion::physical_optimizer::enforce_sorting::replace_with_order_preserving_variants::OrderPreservationContext;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec, utils};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::scalar_subquery::ScalarSubqueryExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::tree_node::PlanContext;
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::windows::{BoundedWindowAggExec, WindowAggExec};
use datafusion::physical_plan::{ExecutionPlan, SortOrderPushdownResult};

use crate::block::set::BlockSet;

// reason: in DataFusion 56.0, sort pushdown forwards output fetch below OFFSET and other
// row-reducing operators. Its other requirement passes retain each operator's own row bound.
#[derive(Debug)]
pub(crate) struct EnsureRequirements;

impl PhysicalOptimizerRule for EnsureRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = PlanWithKeyRequirements::new_default(plan)
            .transform_down(
                datafusion::physical_optimizer::enforce_distribution::adjust_input_keys_ordering,
            )
            .data()?
            .plan;
        // reason: the next step computes a window from the end its input begins with.
        let directed = Directed::new_default(plan).transform_down(direct).data()?.plan;
        let statistics = datafusion::physical_plan::statistics::StatisticsContext::new();
        let distributed = DistributionContext::new_default(directed)
            .transform_up(|context| datafusion::physical_optimizer::enforce_distribution::ensure_distribution_with_stats(context, config, &statistics))
            .data()?;
        let sorted = PlanWithCorrespondingSort::new_default(distributed.plan)
            .transform_up(datafusion::physical_optimizer::enforce_sorting::ensure_sorting)?
            .data;
        let preserved = OrderPreservationContext::new_default(sorted.plan)
            .transform_up(|context| {
                datafusion::physical_optimizer::enforce_sorting::replace_with_order_preserving_variants::replace_with_order_preserving_variants(context, false, true, config)
            })
            .data()?;
        preserved
            .plan
            .transform_up(|node| {
                Ok(Transformed::yes(
                    datafusion::physical_optimizer::enforce_sorting::replace_with_partial_sort(
                        node,
                    )?,
                ))
            })
            .data()
    }

    fn name(&self) -> &str {
        "EnsureRequirements"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A plan and the first key by which its parent sorts.
type Directed = PlanContext<Option<PhysicalSortExpr>>;

/// Turns a scan whose order serves the key of its parent to read from its end, or gives each child
/// its key. A sort keeps its fetch until `ensure_sorting` replaces a satisfied sort with a limit at
/// that same position.
fn direct(mut node: Directed) -> Result<Transformed<Directed>> {
    let key = node.data.take();
    if let Some(join) = node.plan.downcast_ref::<HashJoinExec>()
        && let Some(merge) = merge_join(join, key.as_ref())?
    {
        let merge = Directed::new(Arc::new(merge), None, Vec::new());
        return Ok(Transformed::new(merge, true, TreeNodeRecursion::Jump));
    }
    if node.children.is_empty() {
        if let Some(first) = key
            && node.plan.fetch().is_none()
            && first.options.descending
            && let Some(column) = first.expr.downcast_ref::<Column>()
            && matches!(column.name(), "block" | "timestamp")
            && let SortOrderPushdownResult::Exact { inner } =
                node.plan.try_pushdown_sort(&[first])?
        {
            node.plan = inner;
        }
        return Ok(Transformed::yes(node));
    }
    let required = node.plan.required_input_ordering();
    // reason: a plan states one required order for each of its children.
    for ((index, child), order) in node.children.iter_mut().enumerate().zip(required) {
        child.data = match order {
            Some(order) => {
                let first = PhysicalSortExpr::from(order.into_single().first().clone());
                let turned = Some(first.reverse())
                    .filter(|turned| key.as_ref() == Some(turned) && reversible(&node.plan));
                Some(turned.unwrap_or(first)).filter(|first| first.options.descending)
            }
            None => child_key(node.plan.as_ref(), index, key.as_ref()),
        };
    }
    Ok(Transformed::yes(node))
}

/// Whether a window reads its rows from the other end as well, and holds as few of them.
fn reversible(plan: &Arc<dyn ExecutionPlan>) -> bool {
    let exprs = if let Some(window) = plan.downcast_ref::<BoundedWindowAggExec>() {
        window.window_expr()
    } else if let Some(window) = plan.downcast_ref::<WindowAggExec>() {
        window.window_expr()
    } else {
        return false;
    };
    exprs.iter().all(|expr| expr.get_reverse_expr().is_some_and(|expr| expr.uses_bounded_memory()))
}

/// The key that puts the rows of child `index` in the order in which `plan` returns them by `key`.
fn child_key(
    plan: &dyn ExecutionPlan,
    index: usize,
    key: Option<&PhysicalSortExpr>,
) -> Option<PhysicalSortExpr> {
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return Some(sort.expr().first().clone());
    }
    let key = key.filter(|_| plan.fetch().is_none())?;
    let column = child_column(plan, index, key.expr.downcast_ref::<Column>()?.index())?;
    let schema = plan.children().get(index)?.schema();
    let column = Column::new(schema.field(column).name(), column);
    Some(PhysicalSortExpr::new(Arc::new(column), key.options))
}

/// A selective build can prune the other scan with a dynamic filter. Merge
/// only unfiltered scans of the same blocks in their native order.
fn merge_join(
    join: &HashJoinExec,
    order: Option<&PhysicalSortExpr>,
) -> Result<Option<SortMergeJoinExec>> {
    let [(left, right)] = join.on() else { return Ok(None) };
    if join.join_type != JoinType::Inner || join.contains_projection() || join.fetch().is_some() {
        return Ok(None);
    }
    if !is_block(left) || !is_block(right) {
        return Ok(None);
    }
    let Some(blocks) = merge_blocks(join.left().as_ref()) else { return Ok(None) };
    if merge_blocks(join.right().as_ref()) != Some(blocks) {
        return Ok(None);
    }
    let options = match order {
        Some(first) if is_block(&first.expr) => first.options,
        _ => SortOptions::new(false, false),
    };
    let Some(left) = ordered(join.left(), left, options)? else { return Ok(None) };
    let Some(right) = ordered(join.right(), right, options)? else { return Ok(None) };
    SortMergeJoinExec::try_new(
        left,
        right,
        join.on.clone(),
        join.filter.clone(),
        join.join_type,
        vec![options],
        join.null_equality(),
    )
    .map(Some)
}

fn merge_blocks(mut plan: &dyn ExecutionPlan) -> Option<BlockSet> {
    // Bound: each step removes one projection from the path to the scan.
    while let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        plan = projection.input().as_ref();
    }
    if plan.fetch().is_some() {
        return None;
    }
    let blocks = if let Some(scan) = plan.downcast_ref::<crate::block::Scan>() {
        scan.unfiltered_blocks()?.clone()
    } else if let Some(scan) = plan.downcast_ref::<crate::history::Scan>() {
        scan.unfiltered_blocks()?
    } else {
        plan.downcast_ref::<crate::events::EventsScan>()?.unfiltered_blocks()?.clone()
    };
    if blocks.count() < 2 {
        return None;
    }
    // Genesis has state but no calls, events or extrinsics.
    Some(blocks.within(&(1..=u32::MAX)))
}

fn is_block(expr: &PhysicalExprRef) -> bool {
    expr.downcast_ref::<Column>().is_some_and(|column| column.name() == "block")
}

fn ordered(
    input: &Arc<dyn ExecutionPlan>,
    key: &PhysicalExprRef,
    options: SortOptions,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let order = PhysicalSortExpr::new(Arc::clone(key), options);
    let SortOrderPushdownResult::Exact { inner } = input.try_pushdown_sort(&[order])? else {
        return Ok(None);
    };
    Ok(Some(inner))
}

/// The column of child `index` whose order the output column `column` keeps.
fn child_column(plan: &dyn ExecutionPlan, index: usize, column: usize) -> Option<usize> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return Some(projection.expr().get(column)?.expr.downcast_ref::<Column>()?.index());
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        return projected(filter.projection().as_deref(), column);
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return probe_column(join, index, column);
    }
    if let Some(unnest) = plan.downcast_ref::<UnnestExec>() {
        let input = unnest.input().schema().index_of(unnest.schema().field(column).name()).ok()?;
        let nested = unnest.struct_column_indices().contains(&input)
            || unnest.list_column_indices().iter().any(|list| list.index_in_input_schema == input);
        return if nested { None } else { Some(input) };
    }
    let main = index == 0 && plan.is::<ScalarSubqueryExec>();
    if main || plan.is::<CoalescePartitionsExec>() || plan.is::<UnionExec>() {
        Some(column)
    } else {
        None
    }
}

/// A join returns its rows in the order of the side it probes with, unless it returns rows of the
/// side it holds after them. Only an inner join has no row in which the keys it compares differ.
fn probe_column(join: &HashJoinExec, index: usize, column: usize) -> Option<usize> {
    if !join.maintains_input_order().get(index).copied()? {
        return None;
    }
    let (left, right) = (join.left().schema(), join.right().schema());
    let (_, columns) = utils::build_join_schema(&left, &right, join.join_type());
    let column = columns.get(projected(join.projection.as_deref(), column)?)?;
    match column.side {
        JoinSide::Right => return Some(column.index),
        JoinSide::Left if join.join_type == JoinType::Inner => {}
        JoinSide::Left | JoinSide::None => return None,
    }
    for (held, probe) in join.on() {
        if let Some(held) = held.downcast_ref::<Column>()
            && held.index() == column.index
            && let Some(probe) = probe.downcast_ref::<Column>()
        {
            return Some(probe.index());
        }
    }
    None
}

fn projected(projection: Option<&[usize]>, column: usize) -> Option<usize> {
    match projection {
        Some(columns) => columns.get(column).copied(),
        None => Some(column),
    }
}
