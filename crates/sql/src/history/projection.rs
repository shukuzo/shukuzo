use crate::history::{HistoryTable, Selection, Typed};
use crate::session::Depth;
use crate::{error::external, table};
use arrow::datatypes::{DataType, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::{DefaultTableSource, provider_as_source};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::functions::core::getfield::GetFieldFunc;
use datafusion::logical_expr::{Expr, LogicalPlan, Projection, TableScan, TableScanBuilder};
use datafusion::optimizer::{ApplyOrder, OptimizerConfig, OptimizerRule};
use std::sync::Arc;

/// Narrows a typed history scan's `value` to the paths the projection directly above it reads,
/// before physical planning, so the source decodes only those paths and no plan node carries
/// the whole declared value type.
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
        let provider = scan
            .source
            .downcast_ref::<DefaultTableSource>()
            .and_then(|source| source.table_provider.downcast_ref::<HistoryTable>());
        let Some(raw) = provider else { return Ok(Transformed::no(plan)) };
        let Some(narrowed) = narrow(raw, scan, &projection.expr)? else {
            return Ok(Transformed::no(plan));
        };
        let scan =
            TableScanBuilder::new(scan.table_name.clone(), provider_as_source(Arc::new(narrowed)))
                .with_projection(scan.projection.clone())
                .with_filters(scan.filters.clone())
                .with_fetch(scan.fetch)
                .with_statistics_requests(scan.statistics_requests.clone())
                .build()?;
        let projection =
            Projection::try_new(projection.expr.clone(), Arc::new(LogicalPlan::TableScan(scan)))?;
        Ok(Transformed::yes(LogicalPlan::Projection(projection)))
    }
}

/// The source column and field names `expression` reads, a column or a `get_field` chain over it.
fn path<'expression>(
    expression: &'expression Expr,
    scan: &TableScan,
    depth: Depth,
) -> Option<(usize, Vec<&'expression str>)> {
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only a column or a field access names a value path"
    )]
    match expression {
        Expr::Column(column) => {
            let index = scan.projected_schema.maybe_index_of_column(column)?;
            let source = match &scan.projection {
                Some(columns) => *columns.get(index)?,
                None => index,
            };
            Some((source, Vec::new()))
        }
        Expr::ScalarFunction(function) if function.func.inner().is::<GetFieldFunc>() => {
            let (root, mut names) = path(function.args.first()?, scan, depth.descend()?)?;
            for name in function.args.get(1..)? {
                let Expr::Literal(name, _) = name else { return None };
                names.push(name.try_as_str()??);
            }
            Some((root, names))
        }
        _ => None,
    }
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
fn selected<'expressions>(
    expressions: impl IntoIterator<Item = &'expressions Expr>,
    scan: &TableScan,
    value: usize,
    data_type: &DataType,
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
            if let Some((root, names)) = path(expression, scan, Depth::ROOT)
                && root == value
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

/// `raw` declaring and decoding only the paths of `value` that `expressions` and the scan's
/// filters read, none when they read it whole or not at all.
fn narrow(
    raw: &HistoryTable,
    scan: &TableScan,
    expressions: &[Expr],
) -> Result<Option<HistoryTable>> {
    let Ok(value) = raw.schema.index_of("value") else { return Ok(None) };
    if raw.selection.is_some()
        || scan.projection.as_ref().is_some_and(|columns| !columns.contains(&value))
        || raw.inputs.iter().any(|input| {
            input.typed.as_ref().is_none_or(|typed| {
                typed.declared.storage.is_none() && typed.declared.extrinsics.is_none()
            })
        })
    {
        return Ok(None);
    }
    let selection = selected(
        expressions.iter().chain(&scan.filters),
        scan,
        value,
        raw.schema.field(value).data_type(),
    )?;
    let Some(paths) = selection else { return Ok(None) };
    let Some(first) = raw.inputs.first().and_then(|input| input.typed.as_ref()) else {
        return Ok(None);
    };
    let memory = Arc::new(MemoryConsumer::new("history value paths").register(&raw.pool));
    memory.try_grow(
        paths.iter().map(|path| size_of::<Vec<usize>>() + size_of_val(path.as_slice())).sum(),
    )?;
    let paths: Arc<[Vec<usize>]> = Arc::from(paths);
    let programs = crate::history::programs(&raw.inputs, &paths, &memory)?;
    let selected = crate::history::compiled(&programs, &first.declared.metadata)?;
    let fields = schema(first, &selected, &paths, &memory)?;
    if fields == raw.schema && first.aligned.is_none() {
        return Ok(None);
    }
    Ok(Some(HistoryTable {
        inputs: raw.inputs.clone(),
        outcomes: raw.outcomes.clone(),
        schema: match &raw.outcomes {
            Some(outcomes) => outcomes.schema(&fields),
            None => fields,
        },
        selection: Some(Selection { _memory: memory, programs }),
        block_shares: raw.block_shares,
        pool: Arc::clone(&raw.pool),
    }))
}

fn schema(
    typed: &Typed,
    selected: &shukuzo_store::schema::Selected,
    paths: &[Vec<usize>],
    memory: &Arc<MemoryReservation>,
) -> Result<SchemaRef> {
    if let Some(aligned) = &typed.aligned {
        let schema = aligned.fields();
        let index = schema.index_of("value")?;
        let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
        let mut fields = Vec::from(&**schema.fields());
        let field = fields.get_mut(index).expect("the index names the value in these fields");
        *field =
            shukuzo_core::decode::select(field, &paths).map_err(external("history projection"))?;
        let fields = Arc::new(arrow::datatypes::Schema::new(fields));
        let Some(bytes) = schema_bytes(&fields)?.checked_mul(4) else { return Err(overflow()) };
        memory.try_grow(bytes)?;
        return Ok(table::views(&fields));
    }
    let fields = if let Some(storage) = &typed.declared.storage {
        storage.selected_fields(typed.columns.as_deref(), Some(selected))
    } else if let Some(table) = &typed.declared.extrinsics {
        shukuzo_store::schema::extrinsics_selected_fields(
            table,
            typed.columns.as_deref(),
            Some(selected),
        )
    } else {
        return Err(DataFusionError::Internal(String::from("typed history has no decoder")));
    };
    let fields = fields.map_err(external("history projection"))?;
    let Some(bytes) = schema_bytes(&fields)?.checked_mul(4) else { return Err(overflow()) };
    memory.try_grow(bytes)?;
    Ok(table::views(&fields))
}

fn overflow() -> DataFusionError {
    DataFusionError::ResourcesExhausted(String::from("history projection allocation overflow"))
}

fn schema_bytes(schema: &SchemaRef) -> Result<usize> {
    // History declarations use Schema::new; their top-level metadata is empty.
    let bytes = size_of::<arrow::datatypes::Schema>().checked_add(schema.fields().size());
    let Some(bytes) = bytes else { return Err(overflow()) };
    Ok(bytes)
}

pub(crate) fn memory(
    columns: Option<&Vec<usize>>,
    pool: &Arc<dyn MemoryPool>,
) -> Result<Arc<MemoryReservation>> {
    // Shared inputs keep their store owners; charge this scan's column list and Arc.
    let count = match columns {
        Some(columns) => columns.len(),
        None => 0,
    };
    let bytes = size_of::<HistoryTable>() + 4 * size_of::<usize>() + count * 2 * size_of::<usize>();
    let memory = MemoryConsumer::new("history projection metadata").register(pool);
    memory.try_grow(bytes)?;
    Ok(Arc::new(memory))
}

#[cfg(test)]
mod tests;
