use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::enforce_distribution::{
    DistributionContext, PlanWithKeyRequirements,
};
use datafusion::physical_optimizer::enforce_sorting::replace_with_order_preserving_variants::OrderPreservationContext;
use datafusion::physical_optimizer::enforce_sorting::{
    PlanWithCorrespondingCoalescePartitions, PlanWithCorrespondingSort,
};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::unnest::UnnestExec;
use datafusion::physical_plan::{ExecutionPlan, SortOrderPushdownResult};

// reason: in DataFusion 55.0, sort pushdown forwards output fetch below OFFSET and other
// row-reducing operators. Its other requirement passes retain each operator's own row bound.
#[derive(Debug)]
pub(crate) struct EnsureRequirements;

impl PhysicalOptimizerRule for EnsureRequirements {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = if config.optimizer.top_down_join_key_reordering {
            PlanWithKeyRequirements::new_default(plan)
                .transform_down(datafusion::physical_optimizer::enforce_distribution::adjust_input_keys_ordering)
                .data()?
                .plan
        } else {
            plan.transform_up(|plan| Ok(Transformed::yes(datafusion::physical_optimizer::enforce_distribution::reorder_join_keys_to_inputs(plan)?)))
                .data()?
        };
        let distributed = DistributionContext::new_default(plan)
            .transform_up(|context| {
                datafusion::physical_optimizer::enforce_distribution::ensure_distribution(
                    context, config,
                )
            })
            .data()?;
        let mut key = None;
        let directed = distributed.plan.transform_down(|node| direct(node, &mut key)).data()?;
        let sorted = PlanWithCorrespondingSort::new_default(directed)
            .transform_up(datafusion::physical_optimizer::enforce_sorting::ensure_sorting)?
            .data;
        let ordered = if config.optimizer.repartition_sorts {
            PlanWithCorrespondingCoalescePartitions::new_default(sorted.plan)
                .transform_up(datafusion::physical_optimizer::enforce_sorting::parallelize_sorts)
                .data()?
                .plan
        } else {
            sorted.plan
        };
        let preserved = OrderPreservationContext::new_default(ordered)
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

/// Only unary operators pass a key to their child. The sort keeps its fetch until
/// `ensure_sorting` replaces a satisfied sort with a limit at that same position.
fn direct(
    plan: Arc<dyn ExecutionPlan>,
    key: &mut Option<PhysicalSortExpr>,
) -> Result<Transformed<Arc<dyn ExecutionPlan>>> {
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        let first = sort.expr().first();
        *key = Some(first.clone());
    } else if let Some(first) = key.take()
        && plan.fetch().is_none()
        && let Some(column) = first.expr.downcast_ref::<Column>()
    {
        if let Some(expr) = input_column(plan.as_ref(), column) {
            *key = Some(PhysicalSortExpr::new(Arc::new(expr), first.options));
        } else if plan.children().is_empty()
            && matches!(column.name(), "block" | "timestamp")
            && first.options.descending
            && let SortOrderPushdownResult::Exact { inner } = plan.try_pushdown_sort(&[first])?
        {
            return Ok(Transformed::yes(inner));
        }
    }
    Ok(Transformed::no(plan))
}

fn input_column(plan: &dyn ExecutionPlan, column: &Column) -> Option<Column> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        return projection.expr().get(column.index())?.expr.downcast_ref::<Column>().cloned();
    }
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let index = match filter.projection() {
            Some(indices) => *indices.get(column.index())?,
            None => column.index(),
        };
        return Some(Column::new(column.name(), index));
    }
    let unnest = plan.downcast_ref::<UnnestExec>()?;
    let index = unnest.input().schema().index_of(column.name()).ok()?;
    if unnest.struct_column_indices().contains(&index)
        || unnest.list_column_indices().iter().any(|list| list.index_in_input_schema == index)
    {
        return None;
    }
    Some(Column::new(column.name(), index))
}
