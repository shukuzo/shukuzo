use crate::session::Depth;
use arrow::datatypes::{DataType, Field};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TransformedResult as _, TreeNode as _};
use datafusion::common::{Result, ScalarValue};
use datafusion::functions::core::{get_field, named_struct};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::enforce_distribution::{
    DistributionContext, PlanWithKeyRequirements, adjust_input_keys_ordering, ensure_distribution,
    reorder_join_keys_to_inputs,
};
use datafusion::physical_optimizer::enforce_sorting::replace_with_order_preserving_variants::{
    OrderPreservationContext, replace_with_order_preserving_variants,
};
use datafusion::physical_optimizer::enforce_sorting::{
    PlanWithCorrespondingCoalescePartitions, PlanWithCorrespondingSort, ensure_sorting,
    parallelize_sorts, replace_with_partial_sort,
};
use datafusion::physical_plan::joins::CrossJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use std::sync::Arc;

// reason: DataFusion 55.0's sort-pushdown pass forwards output fetch below OFFSET and other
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
                .transform_down(adjust_input_keys_ordering)
                .data()?
                .plan
        } else {
            plan.transform_up(|plan| Ok(Transformed::yes(reorder_join_keys_to_inputs(plan)?)))
                .data()?
        };
        let distributed = DistributionContext::new_default(plan)
            .transform_up(|context| distribute(context, config))
            .data()?;
        let sorted = PlanWithCorrespondingSort::new_default(distributed.plan)
            .transform_up(ensure_sorting)?
            .data;
        let ordered = if config.optimizer.repartition_sorts {
            PlanWithCorrespondingCoalescePartitions::new_default(sorted.plan)
                .transform_up(parallelize_sorts)
                .data()?
                .plan
        } else {
            sorted.plan
        };
        let preserved = OrderPreservationContext::new_default(ordered)
            .transform_up(|context| {
                replace_with_order_preserving_variants(context, false, true, config)
            })
            .data()?;
        preserved
            .plan
            .transform_up(|node| Ok(Transformed::yes(replace_with_partial_sort(node)?)))
            .data()
    }

    fn name(&self) -> &str {
        "EnsureRequirements"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Keep a small block-first `TopK` on its ordered cursor before distribution inserts a gather.
fn distribute(
    mut context: DistributionContext,
    config: &ConfigOptions,
) -> Result<Transformed<DistributionContext>> {
    let input = if config.optimizer.enable_sort_pushdown
        && let Some(top) = context.plan.downcast_ref::<SortExec>()
        && let Some(fetch) = top.fetch()
        && top.input().properties().partitioning.partition_count() > 1
        && let Some(first) = top.expr().first().expr.downcast_ref::<Column>()
    {
        serial_input(top.input(), first.index(), fetch, Depth::ROOT)?
    } else {
        None
    };
    let Some(input) = input else { return ensure_distribution(context, config) };
    let child = context.children.first_mut().expect("the sort has one input");
    *child = DistributionContext::new_default(input);
    let mut result = ensure_distribution(context.update_plan_from_children()?, config)?;
    result.transformed = true;
    Ok(result)
}

/// Follows the sort's first column through direct projections and aliases only.
fn serial_input(
    plan: &Arc<dyn ExecutionPlan>,
    column: usize,
    fetch: usize,
    depth: Depth,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(projection) = plan.downcast_ref::<ProjectionExec>() else {
        return Ok(crate::history::serial_top(plan.as_ref(), column, fetch));
    };
    let Some(field) =
        projection.expr().get(column).and_then(|field| field.expr.downcast_ref::<Column>())
    else {
        return Ok(None);
    };
    let Some(below) = depth.descend() else { return Ok(None) };
    serial_input(projection.input(), field.index(), fetch, below)?
        .map(|input| replace_children_if_necessary(Arc::clone(plan), vec![input]))
        .transpose()
}

const LIST_MEMBER: &str = "value";

/// The pinned query engine extracts a list scalar when broadcasting a build-side row, replacing its
/// child field with a new field that lacks metadata. Its struct scalar retains the fields.
pub(crate) fn preserve_join_lists(
    plan: Arc<dyn ExecutionPlan>,
    config: &Arc<ConfigOptions>,
) -> Result<Arc<dyn ExecutionPlan>> {
    plan.transform_up(|node| {
        let Some(join) = node.downcast_ref::<CrossJoinExec>() else {
            return Ok(Transformed::no(node));
        };
        let left = join.left().schema();
        if !left.fields().iter().any(|field| has_list_metadata(field)) {
            return Ok(Transformed::no(node));
        }
        let member: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::from(LIST_MEMBER)));
        let mut expressions = Vec::with_capacity(left.fields().len());
        for (index, field) in left.fields().iter().enumerate() {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
            let expression = if has_list_metadata(field) {
                Arc::new(ScalarFunctionExpr::try_new(
                    named_struct(),
                    vec![Arc::clone(&member), column],
                    &left,
                    Arc::clone(config),
                )?)
            } else {
                column
            };
            expressions.push((expression, field.name().clone()));
        }
        let input = ProjectionExec::try_new(expressions, Arc::clone(join.left()))?;
        let wrapped = CrossJoinExec::new(Arc::new(input), Arc::clone(join.right()));
        Ok(Transformed::yes(Arc::new(unpack_lists(wrapped, &join.schema(), config)?)))
    })
    .data()
}

fn unpack_lists(
    join: CrossJoinExec,
    original: &arrow::datatypes::Schema,
    config: &Arc<ConfigOptions>,
) -> Result<ProjectionExec> {
    let schema = join.schema();
    let left = join.left().schema().fields().len();
    let member: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::from(LIST_MEMBER)));
    let mut expressions = Vec::with_capacity(original.fields().len());
    for (index, field) in original.fields().iter().enumerate() {
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new(field.name(), index));
        let expression = if index < left && has_list_metadata(field) {
            Arc::new(
                ScalarFunctionExpr::try_new(
                    get_field(),
                    vec![column, Arc::clone(&member)],
                    &schema,
                    Arc::clone(config),
                )?
                .with_nullable(field.is_nullable()),
            )
        } else {
            column
        };
        expressions.push((expression, field.name().clone()));
    }
    ProjectionExec::try_new_with_schema_metadata(expressions, Arc::new(join), original)
}

fn has_list_metadata(field: &Field) -> bool {
    #[expect(clippy::wildcard_enum_match_arm, reason = "the scalar builder replaces list fields")]
    match field.data_type() {
        DataType::List(item)
        | DataType::LargeList(item)
        | DataType::ListView(item)
        | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _) => !item.metadata().is_empty(),
        _ => false,
    }
}
