//! A block scan can reverse the blocks, never the positions within one block.

use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::{ExecutionPlan, PlanProperties, SortOrderPushdownResult};
use shukuzo_store::import::Direction;

/// Only the prefix of the order still in the projection is known.
pub(crate) fn properties(schema: &SchemaRef, columns: &[&str]) -> PlanProperties {
    let mut equivalence = EquivalenceProperties::new(Arc::clone(schema));
    let mut keys = Vec::with_capacity(columns.len());
    for &name in columns {
        let Some((index, _)) = schema.fields().find(name) else { break };
        let column = Arc::new(Column::new(name, index));
        keys.push(PhysicalSortExpr::new(column, SortOptions::new(false, false)));
    }
    equivalence.add_ordering(keys);
    PlanProperties::new(
        equivalence,
        Partitioning::UnknownPartitioning(1),
        EmissionType::Incremental,
        Boundedness::Bounded,
    )
}

/// A limit already chose rows from one end of the scan. Neither a new fetch nor a sort can
/// change that choice.
pub(crate) fn fetch(held: Option<usize>, requested: Option<usize>) -> Option<usize> {
    match (held, requested) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(bound), None) | (None, Some(bound)) => Some(bound),
        (None, None) => None,
    }
}

pub(crate) fn pushdown<F: FnOnce(Direction, Arc<PlanProperties>) -> Arc<dyn ExecutionPlan>>(
    scan: &dyn ExecutionPlan,
    order: &[PhysicalSortExpr],
    read: F,
) -> Result<SortOrderPushdownResult<Arc<dyn ExecutionPlan>>> {
    let Some(current) = scan.properties().output_ordering() else {
        return Ok(SortOrderPushdownResult::Unsupported);
    };
    let Some(first) = order.first() else { return Ok(SortOrderPushdownResult::Unsupported) };
    if !first.expr.eq(&current.first().expr) {
        return Ok(SortOrderPushdownResult::Unsupported);
    }
    let descending = first.options.descending;
    if scan.fetch().is_some() && descending != current.first().options.descending {
        return Ok(SortOrderPushdownResult::Unsupported);
    }
    let keys = core::iter::once(first.clone()).chain(current.iter().skip(1).cloned());
    let equivalence = EquivalenceProperties::new_with_orderings(scan.schema(), [keys]);
    let exact = order.len() == 1 || equivalence.ordering_satisfy(order.iter().cloned())?;
    let properties = scan.properties().as_ref().clone().with_eq_properties(equivalence);
    let direction = if descending { Direction::Reverse } else { Direction::Forward };
    let inner = read(direction, Arc::new(properties));
    Ok(if exact {
        SortOrderPushdownResult::Exact { inner }
    } else {
        SortOrderPushdownResult::Inexact { inner }
    })
}
