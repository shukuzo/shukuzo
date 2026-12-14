//! The sort a scan reading its rows in the order of one column, forwards or backwards, takes.

use std::sync::Arc;

use datafusion::physical_expr::PhysicalSortExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::{ExecutionPlan, SortOrderPushdownResult};

/// How a scan reads its rows.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Reading {
    /// Whether the scan reads its column's order backwards.
    pub reverse: bool,
    /// Whether the scan holds a limit.
    pub limited: bool,
}

/// The answer to `DataFusion`'s request to sort by `order` from a scan that reads its rows in
/// `column` order, backwards where `reverse`, and holds a limit where `limited`. An order that
/// starts with `column` is taken: the scan reads in its first key's direction, which `scan`
/// builds and declares, and is the whole order where it has one key; with more keys the sort
/// stays above the scan and stops once its first key has passed its last row. A scan holding a
/// limit never changes direction: its limit chose the rows from its own end.
pub(crate) fn pushdown<F: FnOnce(&PhysicalSortExpr) -> Arc<dyn ExecutionPlan>>(
    column: &str,
    reading: Reading,
    order: &[PhysicalSortExpr],
    scan: F,
) -> SortOrderPushdownResult<Arc<dyn ExecutionPlan>> {
    let Reading { reverse, limited } = reading;
    let Some(first) = order.first() else { return SortOrderPushdownResult::Unsupported };
    if first.expr.downcast_ref::<Column>().is_none_or(|sorted| sorted.name() != column)
        || limited && first.options.descending != reverse
    {
        return SortOrderPushdownResult::Unsupported;
    }
    let inner = scan(first);
    match order.len() {
        1 => SortOrderPushdownResult::Exact { inner },
        _ => SortOrderPushdownResult::Inexact { inner },
    }
}
