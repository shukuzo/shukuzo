use crate::session::Depth;
use arrow::array::{AsArray as _, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider as _, Session, TableProvider,
};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{DFSchema, DataFusionError, Result, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::sync::Arc;

pub(crate) fn requested(references: &[TableReference], catalog: &str) -> bool {
    references.iter().any(|name| {
        name.schema() == Some("information_schema")
            && name.catalog().is_none_or(|name| name == catalog)
    })
}

pub(crate) fn prune(plan: LogicalPlan, state: Option<&SessionState>) -> Result<LogicalPlan> {
    let Some(state) = state else { return Ok(plan) };
    let catalogs = state.catalog_list();
    Ok(plan.transform_up_with_subqueries(|plan| Ok(columns(plan, catalogs)))?.data)
}

fn columns(plan: LogicalPlan, catalogs: &Arc<dyn CatalogProviderList>) -> Transformed<LogicalPlan> {
    if let LogicalPlan::TableScan(mut scan) = plan {
        if scan.table_name.schema() == Some("information_schema")
            && scan.table_name.table() == "columns"
        {
            let schema = scan.source.schema();
            scan.source =
                provider_as_source(Arc::new(Columns { catalogs: Arc::clone(catalogs), schema }));
            return Transformed::yes(LogicalPlan::TableScan(scan));
        }
        return Transformed::no(LogicalPlan::TableScan(scan));
    }
    Transformed::no(plan)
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
        let mut supported = Vec::with_capacity(filters.len());
        for filter in filters {
            supported.push(if name_filter(filter, Depth::ROOT) {
                TableProviderFilterPushDown::Exact
            } else {
                TableProviderFilterPushDown::Unsupported
            });
        }
        Ok(supported)
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let names = Schema::new(Vec::from(
            ["table_catalog", "table_schema", "table_name"]
                .map(|name| Field::new(name, DataType::Utf8, false)),
        ));
        let df_schema = DFSchema::try_from(names.clone())?;
        let names = Arc::new(names);
        let filters: Vec<_> = filters
            .iter()
            .map(|filter| state.create_physical_expr(filter.clone(), &df_schema))
            .collect::<Result<_>>()?;
        let catalogs = MemoryCatalogProviderList::new();
        for name in self.catalogs.catalog_names() {
            let Some(catalog) = self.catalogs.catalog(&name) else { continue };
            let selected = MemoryCatalogProvider::new();
            for schema_name in catalog.schema_names() {
                let Some(schema) = catalog.schema(&schema_name) else { continue };
                let names_in_schema = schema.table_names();
                let kept = kept_tables(&names, &name, &schema_name, names_in_schema, &filters)?;
                let matching = matching_tables(schema.as_ref(), kept).await?;
                if !matching.table_names().is_empty() {
                    let _ = selected.register_schema(&schema_name, Arc::new(matching))?;
                }
            }
            let _ = catalogs.register_catalog(name, Arc::new(selected));
        }
        let provider = InformationSchemaProvider::new(Arc::new(catalogs));
        let Some(columns) = provider.table("columns").await? else {
            return Err(DataFusionError::Internal(String::from(
                "information_schema.columns is unavailable",
            )));
        };
        columns.scan(state, projection, &[], limit).await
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

fn name_filter(expr: &Expr, depth: Depth) -> bool {
    let Some(below) = depth.descend() else { return false };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only name comparisons can filter discovery"
    )]
    match expr {
        Expr::BinaryExpr(binary)
            if matches!(
                binary.op,
                datafusion::logical_expr::Operator::And | datafusion::logical_expr::Operator::Or
            ) =>
        {
            name_filter(&binary.left, below) && name_filter(&binary.right, below)
        }
        Expr::Not(input) => name_filter(input, below),
        Expr::BinaryExpr(binary) => {
            let left_name = name(&binary.left) && literal(&binary.right);
            let compares_names = left_name || (name(&binary.right) && literal(&binary.left));
            matches!(
                binary.op,
                datafusion::logical_expr::Operator::Eq | datafusion::logical_expr::Operator::NotEq
            ) && compares_names
        }
        Expr::Like(like) => name(&like.expr) && literal(&like.pattern),
        Expr::InList(list) => name(&list.expr) && list.list.iter().all(literal),
        _ => false,
    }
}

fn literal(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(..))
}

fn name(expr: &Expr) -> bool {
    matches!(expr, Expr::Column(column) if matches!(column.name.as_str(), "table_catalog" | "table_schema" | "table_name"))
}

fn kept_tables(
    schema: &SchemaRef,
    catalog: &str,
    namespace: &str,
    tables: Vec<String>,
    filters: &[Arc<dyn PhysicalExpr>],
) -> Result<Vec<String>> {
    if filters.is_empty() || tables.is_empty() {
        return Ok(tables);
    }
    let count = tables.len();
    let batch = RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(StringArray::from_iter_values(core::iter::repeat_n(catalog, count))),
            Arc::new(StringArray::from_iter_values(core::iter::repeat_n(namespace, count))),
            Arc::new(StringArray::from_iter_values(&tables)),
        ],
    )?;
    let mut kept = vec![true; count];
    for filter in filters {
        let matches = filter.evaluate(&batch)?.into_array(count)?;
        // reason: a filter evaluates once per candidate name.
        for (keep, matched) in kept.iter_mut().zip(matches.as_boolean().iter()) {
            *keep &= matched == Some(true);
        }
    }
    // reason: one kept flag was recorded for each candidate.
    Ok(tables
        .into_iter()
        .zip(kept)
        .filter_map(|(name, keep)| if keep { Some(name) } else { None })
        .collect())
}
