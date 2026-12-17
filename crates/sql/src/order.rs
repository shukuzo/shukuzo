//! A backward scan reverses every key of each ordering it provides.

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
    let Some(first) = order.first() else { return Ok(SortOrderPushdownResult::Unsupported) };
    let current = &scan.properties().eq_properties;
    let orders = current.oeq_class();
    let Some(leading) = orders.iter().find(|keys| keys.first().expr.eq(&first.expr)) else {
        return Ok(SortOrderPushdownResult::Unsupported);
    };
    let descending = first.options.descending;
    let reverse = descending != leading.first().options.descending;
    if reverse && scan.fetch().is_some() {
        return Ok(SortOrderPushdownResult::Unsupported);
    }
    let equivalence = if reverse {
        let keys = orders.iter().map(|keys| keys.iter().map(PhysicalSortExpr::reverse));
        EquivalenceProperties::new_with_orderings(scan.schema(), keys)
    } else {
        current.clone()
    };
    let exact = equivalence.ordering_satisfy(order.iter().cloned())?;
    let properties = scan.properties().as_ref().clone().with_eq_properties(equivalence);
    let direction = if descending { Direction::Reverse } else { Direction::Forward };
    let inner = read(direction, Arc::new(properties));
    Ok(if exact {
        SortOrderPushdownResult::Exact { inner }
    } else {
        SortOrderPushdownResult::Inexact { inner }
    })
}
