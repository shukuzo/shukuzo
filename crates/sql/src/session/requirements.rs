use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::enforce_distribution::{
    DistributionContext, PlanWithKeyRequirements,
};
use datafusion::physical_optimizer::enforce_sorting::replace_with_order_preserving_variants::OrderPreservationContext;
use datafusion::physical_optimizer::enforce_sorting::{
    PlanWithCorrespondingCoalescePartitions, PlanWithCorrespondingSort,
};
use datafusion::physical_plan::ExecutionPlan;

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
        let sorted = PlanWithCorrespondingSort::new_default(distributed.plan)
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
