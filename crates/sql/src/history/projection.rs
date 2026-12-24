use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{Column, Result};
use datafusion::datasource::{self, DefaultTableSource};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, TableScan, TableScanBuilder};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};

use crate::error;
use crate::history::HistoryTable;

/// Records the output paths the physical scan needs, preserving the declared types for filters.
#[derive(Debug)]
pub(crate) struct ValuePaths;

impl OptimizerRule for ValuePaths {
    fn name(&self) -> &str {
        "history_value_paths"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Projection(projection) = &plan else { return Ok(Transformed::no(plan)) };
        let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
            return Ok(Transformed::no(plan));
        };
        let Some(source) = scan.source.downcast_ref::<DefaultTableSource>() else {
            return Ok(Transformed::no(plan));
        };
        let table = &source.table_provider;
        let narrowed: Arc<dyn datafusion::catalog::TableProvider> =
            if let Some(raw) = table.downcast_ref::<HistoryTable>() {
                let Some(narrowed) = narrow(raw, scan, &projection.expr)? else {
                    return Ok(Transformed::no(plan));
                };
                Arc::new(narrowed)
            } else if let Some(events) = table.downcast_ref::<crate::events::EventsTable>() {
                let Some(narrowed) = events.narrow(&projection.expr)? else {
                    return Ok(Transformed::no(plan));
                };
                Arc::new(narrowed)
            } else {
                return Ok(Transformed::no(plan));
            };
        let scan = TableScanBuilder::new(
            scan.table_name.clone(),
            datasource::provider_as_source(narrowed),
        )
        .with_projection(scan.projection.clone())
        .with_filters(scan.filters.clone())
        .with_fetch(scan.fetch)
        .with_statistics_requests((*scan.statistics_requests).clone())
        .build()?;
        let projection =
            Projection::try_new(projection.expr.clone(), Arc::new(LogicalPlan::TableScan(scan)))?;
        Ok(Transformed::yes(LogicalPlan::Projection(projection)))
    }
}

/// The source column and field names `expression` reads, a column or a `get_field` chain over it.
pub(crate) fn path(expression: &Expr) -> Option<(&Column, Vec<&str>)> {
    let mut current = expression;
    let mut groups: Vec<&[Expr]> = Vec::new();
    // Bound: each iteration unwraps one outer `get_field` call toward the root column.
    while let Expr::ScalarFunction(function) = current {
        if !function.func.inner().is::<GetFieldFunc>() {
            return None;
        }
        groups.push(function.args.get(1..)?);
        current = function.args.first()?;
    }
    let Expr::Column(column) = current else { return None };
    let mut names = Vec::new();
    for group in groups.into_iter().rev() {
        for name in group {
            let Expr::Literal(name, _) = name else { return None };
            names.push(name.try_as_str()??);
        }
    }
    Some((column, names))
}

fn fields(mut data_type: &DataType, names: &[&str]) -> Option<Vec<usize>> {
    let mut path = Vec::with_capacity(names.len());
    for name in names {
        let DataType::Struct(fields) = data_type else { return None };
        let index = fields.iter().position(|field| field.name() == *name)?;
        path.push(index);
        data_type = fields.get(index)?.data_type();
    }
    Some(path)
}

/// The paths of source column `value` that `expressions` read, none when one reads it whole.
fn selected<'expressions, Expressions: IntoIterator<Item = &'expressions Expr>>(
    expressions: Expressions,
    scan: &TableScan,
    value: usize,
    data_type: &DataType,
) -> Result<Option<Vec<Vec<usize>>>> {
    ValuePaths::member_paths(expressions, data_type, |column| {
        let Some(index) = scan.projected_schema.maybe_index_of_column(column) else { return false };
        match &scan.projection {
            Some(columns) => columns.get(index) == Some(&value),
            None => index == value,
        }
    })
}

impl ValuePaths {
    pub(crate) fn describe(expression: Expr) -> Result<Expr> {
        let written = expression.transform_down(|part| {
            if let Some((root, names)) = path(&part)
                && !names.is_empty()
            {
                let mut name = root.name.clone();
                for field in names {
                    name.push('.');
                    name.push_str(&datafusion::common::utils::quote_identifier(field));
                }
                return Ok(Transformed::yes(Expr::Column(Column::new_unqualified(name))));
            }
            Ok(Transformed::no(part))
        })?;
        Ok(written.data)
    }

    pub(crate) fn member_paths<
        'expressions,
        I: IntoIterator<Item = &'expressions Expr>,
        F: Fn(&Column) -> bool,
    >(
        expressions: I,
        data_type: &DataType,
        selected: F,
    ) -> Result<Option<Vec<Vec<usize>>>> {
        let mut paths = Vec::new();
        let mut whole = false;
        for expression in expressions {
            let _ = expression.apply(|expression| {
                // reason: a subquery's outer references are not visible to this traversal.
                if matches!(
                    expression,
                    Expr::ScalarSubquery(_)
                        | Expr::Exists(_)
                        | Expr::InSubquery(_)
                        | Expr::SetComparison(_)
                ) {
                    whole = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                if let Some((root, names)) = path(expression)
                    && selected(root)
                    && let Some(path) = fields(data_type, &names)
                {
                    whole |= path.is_empty();
                    paths.push(path);
                    return Ok(TreeNodeRecursion::Jump);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        if whole {
            return Ok(None);
        }
        paths.sort_unstable();
        paths.dedup_by(|next, previous| next.starts_with(previous));
        Ok(Some(paths))
    }
}

/// The output paths are independent of the columns decoded for a filter.
fn narrow(
    raw: &HistoryTable,
    scan: &TableScan,
    expressions: &[Expr],
) -> Result<Option<HistoryTable>> {
    if raw.selection.is_some() || raw.inputs.iter().any(|input| input.typed.is_none()) {
        return Ok(None);
    }
    let mut fields = Vec::from(&**raw.schema.fields());
    let mut paths: Option<crate::history::Paths> = None;
    for (index, field) in fields.iter_mut().enumerate() {
        if !matches!(field.name().as_str(), "value" | "address" | "extensions")
            || scan.projection.as_ref().is_some_and(|columns| !columns.contains(&index))
        {
            continue;
        }
        let Some(selected) = selected(expressions, scan, index, field.data_type())? else {
            continue;
        };
        let borrowed: Vec<_> = selected.iter().map(Vec::as_slice).collect();
        *field = shukuzo_core::decode::select(field, &borrowed)
            .map_err(error::external("history projection"))?;
        if field.name() == "value" {
            paths = Some(Arc::from(selected));
        }
    }
    if fields.as_slice() == raw.schema.fields().as_ref() {
        return Ok(None);
    }
    let fields = Arc::new(arrow::datatypes::Schema::new(fields));
    let mut narrowed = raw.clone();
    narrowed.selection = Some((paths, fields));
    Ok(Some(narrowed))
}

#[cfg(test)]
mod tests;
