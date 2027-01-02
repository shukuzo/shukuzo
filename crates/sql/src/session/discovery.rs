use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray as _, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider as _, Session, TableProvider,
};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, Result, TableReference};
use datafusion::execution::{SendableRecordBatchStream, SessionState, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, Operator, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use futures::TryStreamExt as _;

use crate::call;
use crate::session::arithmetic;

const TABLE_COLUMNS: &[&str] = &["table_catalog", "table_schema", "table_name"];
const ROUTINE_COLUMNS: &[&str] = &["specific_name", "routine_name"];
const PARAMETER_COLUMNS: &[&str] = &["specific_name"];

pub(crate) fn requested(
    references: &[TableReference],
    catalogs: &Arc<dyn CatalogProviderList>,
) -> bool {
    references.iter().any(|name| {
        name.schema() == Some("information_schema")
            && name.catalog().is_none_or(|name| catalogs.catalog(name).is_some())
    })
}

pub(crate) fn prune(
    plan: LogicalPlan,
    discover: Option<(&SessionState, Option<&Arc<call::Listing>>)>,
) -> Result<LogicalPlan> {
    let Some((state, listing)) = discover else { return Ok(plan) };
    let catalogs = state.catalog_list();
    Ok(plan.transform_up_with_subqueries(|plan| replace(plan, catalogs, listing))?.data)
}

fn replace(
    plan: LogicalPlan,
    catalogs: &Arc<dyn CatalogProviderList>,
    listing: Option<&Arc<call::Listing>>,
) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::TableScan(mut scan) = plan else { return Ok(Transformed::no(plan)) };
    if scan.table_name.schema() != Some("information_schema") {
        return Ok(Transformed::no(LogicalPlan::TableScan(scan)));
    }
    let provider: Arc<dyn TableProvider> = match scan.table_name.table() {
        "columns" => {
            Arc::new(Columns { catalogs: Arc::clone(catalogs), schema: scan.source.schema() })
        }
        table @ ("routines" | "parameters") if let Some(listing) = listing => {
            let inner = datafusion::datasource::source_as_provider(&scan.source)?;
            let columns = if table == "routines" { ROUTINE_COLUMNS } else { PARAMETER_COLUMNS };
            Arc::new(Routines { inner, listing: Arc::clone(listing), columns })
        }
        _ => return Ok(Transformed::no(LogicalPlan::TableScan(scan))),
    };
    scan.source = datafusion::datasource::provider_as_source(provider);
    Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
}

#[derive(Debug)]
struct Columns {
    catalogs: Arc<dyn CatalogProviderList>,
    schema: SchemaRef,
}

#[tonic::async_trait]
impl TableProvider for Columns {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(pushdown(filters, TABLE_COLUMNS, &TableProviderFilterPushDown::Exact))
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (names, filters) = compile_filters(state, TABLE_COLUMNS, filters)?;
        let catalogs = MemoryCatalogProviderList::new();
        for name in self.catalogs.catalog_names() {
            let Some(catalog) = self.catalogs.catalog(&name) else { continue };
            let selected = MemoryCatalogProvider::new();
            for schema_name in catalog.schema_names() {
                let Some(schema) = catalog.schema(&schema_name) else { continue };
                let tables = schema.table_names();
                let columns: Vec<ArrayRef> = vec![
                    Arc::new(StringArray::from_iter_values(core::iter::repeat_n(
                        name.as_str(),
                        tables.len(),
                    ))),
                    Arc::new(StringArray::from_iter_values(core::iter::repeat_n(
                        schema_name.as_str(),
                        tables.len(),
                    ))),
                    Arc::new(StringArray::from_iter_values(&tables)),
                ];
                let kept = kept_names(&names, columns, tables, &filters)?;
                let matching = matching_tables(schema.as_ref(), kept).await?;
                if !matching.table_names().is_empty() {
                    let _ = selected.register_schema(&schema_name, Arc::new(matching))?;
                }
            }
            let _ = catalogs.register_catalog(name, Arc::new(selected));
        }
        let provider = InformationSchemaProvider::new(Arc::new(catalogs));
        let Some(columns) = provider.table("columns").await? else {
            return Err(crate::error::defect("information_schema.columns is unavailable"));
        };
        columns.scan(state, projection, &[], limit).await
    }
}

#[derive(Debug)]
struct Routines {
    inner: Arc<dyn TableProvider>,
    listing: Arc<call::Listing>,
    columns: &'static [&'static str],
}

#[tonic::async_trait]
impl TableProvider for Routines {
    fn schema(&self) -> SchemaRef {
        self.inner.schema()
    }

    fn table_type(&self) -> TableType {
        TableType::View
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(pushdown(filters, self.columns, &TableProviderFilterPushDown::Inexact))
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let inner = self.inner.scan(state, projection, &[], limit).await?;
        let schema = inner.schema();
        let (names, filters) = compile_filters(state, self.columns, filters)?;
        let candidates = self.listing.names();
        let values: ArrayRef =
            Arc::new(StringArray::from_iter_values(candidates.iter().map(AsRef::as_ref)));
        let columns = vec![values; self.columns.len()];
        let kept = kept_names(&names, columns, candidates, &filters)?;
        let stream: Arc<dyn PartitionStream> = Arc::new(RoutinesStream {
            schema: Arc::clone(&schema),
            inner,
            listing: Arc::clone(&self.listing),
            kept,
        });
        Ok(Arc::new(StreamingTableExec::try_new(schema, vec![stream], None, [], false, None)?))
    }
}

#[derive(Debug)]
struct RoutinesStream {
    schema: SchemaRef,
    inner: Arc<dyn ExecutionPlan>,
    listing: Arc<call::Listing>,
    kept: Vec<Arc<str>>,
}

impl PartitionStream for RoutinesStream {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let (inner, listing, kept) =
            (Arc::clone(&self.inner), Arc::clone(&self.listing), self.kept.clone());
        let stream = futures::stream::once(async move {
            let mut scalar = ctx.scalar_functions().clone();
            for name in kept {
                let _ = scalar.insert(String::from(name.as_ref()), listing.describe(&name)?);
            }
            let mut aggregate = ctx.aggregate_functions().clone();
            let sum = arithmetic::sum();
            let _ = aggregate.insert(String::from(sum.name()), sum);
            let scoped = Arc::new(TaskContext::new(
                ctx.task_id(),
                ctx.session_id(),
                ctx.session_config().clone(),
                scalar,
                ctx.higher_order_functions().clone(),
                aggregate,
                ctx.window_functions().clone(),
                ctx.runtime_env(),
            ));
            inner.execute(0, scoped)
        })
        .try_flatten();
        Box::pin(RecordBatchStreamAdapter::new(Arc::clone(&self.schema), stream))
    }
}

async fn matching_tables(
    source: &dyn datafusion::catalog::SchemaProvider,
    names: Vec<String>,
) -> Result<MemorySchemaProvider> {
    let matching = MemorySchemaProvider::new();
    for table in names {
        if let Some(provider) = source.table(&table).await? {
            let _ = matching.register_table(table, provider)?;
        }
    }
    Ok(matching)
}

fn pushdown(
    filters: &[&Expr],
    columns: &[&str],
    accepted: &TableProviderFilterPushDown,
) -> Vec<TableProviderFilterPushDown> {
    let mut supported = Vec::with_capacity(filters.len());
    for filter in filters {
        supported.push(if name_filter(filter, columns) {
            accepted.clone()
        } else {
            TableProviderFilterPushDown::Unsupported
        });
    }
    supported
}

fn compile_filters(
    state: &dyn Session,
    columns: &[&str],
    filters: &[Expr],
) -> Result<(SchemaRef, Vec<Arc<dyn PhysicalExpr>>)> {
    let fields: Vec<_> =
        columns.iter().map(|name| Field::new(*name, DataType::Utf8, false)).collect();
    let names = Schema::new(fields);
    let df_schema = DFSchema::try_from(names.clone())?;
    let mut compiled = Vec::with_capacity(filters.len());
    for filter in filters {
        compiled.push(state.create_physical_expr(filter.clone(), &df_schema)?);
    }
    Ok((Arc::new(names), compiled))
}

fn name_filter(expr: &Expr, columns: &[&str]) -> bool {
    let mut stack = vec![expr];
    // Bound: each pop inspects one node of the finite filter expression tree.
    while let Some(current) = stack.pop() {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only name comparisons can filter discovery"
        )]
        match current {
            Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
                stack.push(&binary.right);
                stack.push(&binary.left);
            }
            Expr::Not(input) => stack.push(input),
            Expr::BinaryExpr(binary) => {
                let left_name = name(&binary.left, columns) && literal(&binary.right);
                let compares_names =
                    left_name || (name(&binary.right, columns) && literal(&binary.left));
                if !(matches!(binary.op, Operator::Eq | Operator::NotEq) && compares_names) {
                    return false;
                }
            }
            Expr::Like(like) => {
                if !(name(&like.expr, columns) && literal(&like.pattern)) {
                    return false;
                }
            }
            Expr::InList(list) => {
                if !(name(&list.expr, columns) && list.list.iter().all(literal)) {
                    return false;
                }
            }
            _ => return false,
        }
    }
    true
}

fn literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(..))
}

fn name(expr: &Expr, columns: &[&str]) -> bool {
    matches!(expr, Expr::Column(column) if columns.contains(&column.name.as_str()))
}

fn kept_names<S>(
    schema: &SchemaRef,
    columns: Vec<ArrayRef>,
    candidates: Vec<S>,
    filters: &[Arc<dyn PhysicalExpr>],
) -> Result<Vec<S>> {
    if filters.is_empty() || candidates.is_empty() {
        return Ok(candidates);
    }
    let count = candidates.len();
    let batch = RecordBatch::try_new(Arc::clone(schema), columns)?;
    let mut kept = vec![true; count];
    for filter in filters {
        let matches = filter.evaluate(&batch)?.into_array(count)?;
        // reason: a filter evaluates once per candidate name.
        for (keep, matched) in kept.iter_mut().zip(matches.as_boolean().iter()) {
            *keep &= matched == Some(true);
        }
    }
    // reason: one kept flag was recorded for each candidate.
    Ok(candidates
        .into_iter()
        .zip(kept)
        .filter_map(|(name, keep)| if keep { Some(name) } else { None })
        .collect())
}
