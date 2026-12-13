use crate::arguments;
use crate::session::Depth;
use arrow::array::{AsArray as _, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::information_schema::InformationSchemaProvider;
use datafusion::catalog::{
    CatalogProvider as _, CatalogProviderList, MemoryCatalogProvider, MemoryCatalogProviderList,
    MemorySchemaProvider, SchemaProvider as _, Session, TableProvider,
};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, DFSchema, DataFusionError, Result, ScalarValue, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr::Case;
use datafusion::logical_expr::planner::ContextProvider;
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown, TableType,
    binary_expr, col, lit,
};
use datafusion::physical_plan::{ExecutionPlan, PhysicalExpr};
use std::sync::Arc;

/// What a row of each relation of the default schema is.
pub(crate) const RELATIONS: [(&str, &str); 6] = [
    (
        "blocks",
        "One row per block through the session block: number, hash, parent_hash, timestamp, the roots, header, body and justification. Bounds on number or timestamp read only their blocks.",
    ),
    (
        "chains",
        "One row for the chain the node serves: genesis_hash, name, ss58_format and fork_id.",
    ),
    (
        "events",
        "One row per event: block, timestamp, index, extrinsic_index, phase, event and topics. History; bounds on block are inclusive and default to genesis through the session block, and a statement reads every block of its range or is refused.",
    ),
    (
        "extrinsics",
        "One row per extrinsic: block, timestamp, index, preamble, address, signature, call, extensions, signed_account, success, error, fee and tip. History; bounds on block are inclusive and default to block 1 through the session block, and a statement reads every block of its range or is refused.",
    ),
    (
        "runtime_history",
        "One row per run of blocks that one runtime executes in a call context, through the session block: from_block is inclusive and to_block exclusive.",
    ),
    (
        "runtimes",
        "One row per runtime the chain has executed through the session block: code_hash, the version fields and metadata_identity. Its code is JSON-RPC's `state_getStorage` of `:code`, or the chain spec's for a code substitute.",
    ),
];

/// What a row of a storage entry's relation is: the text before the entry's name and after it.
pub(crate) const ENTRY: [&str; 2] = [
    "One row per key of this storage entry with its typed value at the session block. VERSION AS OF n or TIMESTAMP AS OF t reads a past block, table_versions many blocks, and table_changes('",
    "', block_start, block_end) every change in a block range, both bounds inclusive.",
];

/// The engine's catalogue relation `name` with what the node knows of each row, or `None` for
/// a relation the node adds nothing to.
pub(crate) fn described(
    name: &TableReference,
    context: &dyn ContextProvider,
    executed: &'static [arguments::Function],
) -> Result<Option<LogicalPlan>> {
    if name.schema() != Some("information_schema")
        || !matches!(name.table(), "tables" | "routines" | "parameters")
    {
        return Ok(None);
    }
    let scan =
        LogicalPlanBuilder::scan(name.clone(), context.get_table_source(name.clone())?, None)?;
    let columns = scan.schema().columns();
    let options = context.options();
    let plan = match name.table() {
        "tables" => {
            let text = relation_text(&options.catalog.default_schema).alias("description");
            scan.project(columns.into_iter().map(Expr::Column).chain([text]))?
        }
        "routines" => {
            scan.project(columns.into_iter().map(|column| match column.name.as_str() {
                "description" => function_text(column, executed, |function| function.text),
                "syntax_example" => function_text(column, executed, |function| function.example),
                _ => Expr::Column(column),
            }))?
        }
        _ => parameters(scan, options, executed)?,
    };
    Ok(Some(plan.alias(name.clone())?.build()?))
}

/// The description of a relation by its schema and name.
fn relation_text(default_schema: &str) -> Expr {
    let named =
        RELATIONS.iter().map(|&(name, text)| (Box::new(lit(name)), Box::new(lit(text)))).collect();
    let fixed = Expr::Case(Case::new(Some(Box::new(col("table_name"))), named, None));
    let [before, after] = ENTRY;
    let mut entry = lit(before);
    for part in [col("table_schema"), lit("."), col("table_name"), lit(after)] {
        entry = binary_expr(entry, Operator::StringConcat, part);
    }
    let cases = vec![
        (Box::new(col("table_schema").eq(lit(default_schema))), Box::new(fixed)),
        (Box::new(col("table_schema").not_eq(lit("information_schema"))), Box::new(entry)),
    ];
    Expr::Case(Case::new(None, cases, None))
}

/// `column` of the engine's routines with the node's `text` for each of the node's functions.
fn function_text(
    column: Column,
    executed: &'static [arguments::Function],
    text: fn(&arguments::Function) -> &'static str,
) -> Expr {
    let texts = arguments::described(executed)
        .map(|function| (Box::new(lit(function.name)), Box::new(lit(text(function)))))
        .collect();
    let name = column.name.clone();
    let engine = Some(Box::new(Expr::Column(column)));
    Expr::Case(Case::new(Some(Box::new(col("routine_name"))), texts, engine)).alias(name)
}

/// The engine's parameters, with the node's functions taking theirs from the node's own list:
/// the engine has no row for a table function and no name for a parameter.
fn parameters(
    scan: LogicalPlanBuilder,
    options: &ConfigOptions,
    executed: &'static [arguments::Function],
) -> Result<LogicalPlanBuilder> {
    let mut names = Vec::new();
    let mut rows = Vec::new();
    for function in arguments::described(executed) {
        names.push(lit(function.name));
        // reason: a parameter's position counts from one.
        for (position, parameter) in (1_u64..).zip(function.positional.iter().chain(function.named))
        {
            rows.push(vec![
                lit(options.catalog.default_catalog.as_str()),
                lit(options.catalog.default_schema.as_str()),
                lit(function.name),
                lit(position),
                lit("IN"),
                lit(parameter.name),
                lit(parameter.kind),
                lit(ScalarValue::Utf8(None)),
                lit(parameter.variadic),
                lit(0_u8),
            ]);
        }
    }
    let engine =
        col("parameter_mode").not_eq(lit("IN")).or(col("specific_name").in_list(names, true));
    scan.filter(engine)?.union(LogicalPlanBuilder::values(rows)?.build()?)
}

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
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            name_filter(&binary.left, below) && name_filter(&binary.right, below)
        }
        Expr::Not(input) => name_filter(input, below),
        Expr::BinaryExpr(binary) => {
            let left_name = name(&binary.left) && literal(&binary.right);
            let compares_names = left_name || (name(&binary.right) && literal(&binary.left));
            matches!(binary.op, Operator::Eq | Operator::NotEq) && compares_names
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
