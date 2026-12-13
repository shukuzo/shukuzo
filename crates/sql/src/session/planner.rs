use crate::arguments;
use crate::call::Executor;
use crate::session::discovery;
use crate::tables::{Function, PreparedCall, PreparedStatement};
use core::pin::Pin;
use datafusion::catalog::{CatalogProvider, CatalogProviderList, SchemaProvider, TableProvider};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, TableReference};
use datafusion::datasource::provider_as_source;
use datafusion::execution::SessionState;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, TableType};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::sql::parser::Statement;
use datafusion::sql::sqlparser::ast::{Spanned as _, TableAlias, TableFactor};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Installs prepared inputs just for this statement. The shared declarations remain available
/// to `information_schema` and where a statement needs only a table's declared fields.
pub(crate) async fn statement(
    state: &mut SessionState,
    statement: Statement,
    prepared: PreparedStatement,
    points_by_location: BTreeSet<TableReference>,
    executor: Option<&Arc<Executor>>,
) -> Result<LogicalPlan> {
    // reason: the engine first fetches one provider by name. The relation hook still
    // selects the prepared provider of each authored occurrence.
    let body = prepared.calls.iter().find(|call| call.body).and_then(|call| call.table.as_ref());
    let overrides =
        !prepared.relations.is_empty() || !points_by_location.is_empty() || body.is_some();
    let base = if !overrides && prepared.catalogs.is_empty() {
        None
    } else {
        let relations: Option<Relations> =
            if prepared.relations.is_empty() { None } else { Some(Arc::from(prepared.relations)) };
        let base = Arc::clone(state.catalog_list());
        let options = state.config_options();
        let config = &options.catalog;
        let mut catalogs = prepared.catalogs;
        let mut hidden = BTreeSet::new();
        for name in points_by_location {
            let name = name.resolve(&config.default_catalog, &config.default_schema);
            if !catalogs.contains_key(&name.catalog)
                && let Some(catalog) = base.catalog(&name.catalog)
            {
                let _ = catalogs.insert(Arc::clone(&name.catalog), catalog);
            }
            let _ = hidden.insert(name);
        }
        let hidden = if hidden.is_empty() { None } else { Some(Arc::new(hidden)) };
        if overrides {
            catalog_overrides(&mut catalogs, relations.as_ref(), hidden.as_ref(), body, options);
        }
        state.register_catalog_list(Arc::new(Catalogs {
            base: Arc::clone(&base),
            selected: catalogs,
        }));
        Some(base)
    };
    let mut registered = Vec::new();
    if state.config().information_schema() {
        for function in arguments::functions(executor) {
            let name = function.name;
            let original = state.deregister_udtf(name)?;
            state.register_udtf(
                name,
                Arc::new(Function { name, calls: Arc::clone(&prepared.calls) }),
            );
            registered.push((name, original));
        }
    }
    let calls =
        state.config().get_extension::<Calls>().expect("each session registers a relation planner");
    let calls = calls.bind(prepared.calls, arguments::executed(executor));
    let plan = state.statement_to_plan(statement).await;
    drop(calls);
    for (name, original) in registered {
        if let Some(original) = original {
            state.register_udtf(name, original);
        } else {
            let _ = state.deregister_udtf(name)?;
        }
    }
    if let Some(base) = base {
        state.register_catalog_list(base);
    }
    plan
}

fn catalog_overrides(
    catalogs: &mut BTreeMap<Arc<str>, Arc<dyn CatalogProvider>>,
    relations: Option<&Relations>,
    hidden: Option<&Arc<BTreeSet<datafusion::common::ResolvedTableReference>>>,
    body: Option<&Arc<dyn TableProvider>>,
    options: &Arc<ConfigOptions>,
) {
    for (name, catalog) in catalogs {
        let body =
            if name.as_ref() == options.catalog.default_catalog { body.cloned() } else { None };
        *catalog = Arc::new(Catalog {
            base: Arc::clone(catalog),
            name: Arc::clone(name),
            relations: relations.cloned(),
            hidden: hidden.cloned(),
            body,
            options: Arc::clone(options),
        });
    }
}

/// Applies a native expression rewrite when the plan contains its expression shape.
#[derive(Debug)]
pub(crate) struct Rewrite {
    native: ApplyFunctionRewrites,
    needed: fn(&Expr) -> bool,
}

impl Rewrite {
    pub(crate) fn new(
        rewrite: Arc<dyn FunctionRewrite + Send + Sync>,
        needed: fn(&Expr) -> bool,
    ) -> Self {
        Self { native: ApplyFunctionRewrites::new(vec![rewrite]), needed }
    }
}

impl AnalyzerRule for Rewrite {
    fn name(&self) -> &str {
        self.native.name()
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let found = plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expression| {
                let needs_rewrite =
                    expression.exists(|expression| Ok((self.needed)(expression)))?;
                Ok(if needs_rewrite {
                    TreeNodeRecursion::Stop
                } else {
                    TreeNodeRecursion::Continue
                })
            })
        })?;
        if found == TreeNodeRecursion::Stop { self.native.analyze(plan, config) } else { Ok(plan) }
    }
}

/// Prepared table calls of the statement that currently owns this session.
#[derive(Debug, Default)]
pub(crate) struct Calls(parking_lot::Mutex<Option<Bound>>);

/// What the statement being planned brings: its calls, and the functions its session executes
/// in the runtime.
#[derive(Debug)]
struct Bound {
    calls: Arc<[PreparedCall]>,
    executed: &'static [arguments::Function],
}

impl Calls {
    fn bind(
        &self,
        calls: Arc<[PreparedCall]>,
        executed: &'static [arguments::Function],
    ) -> BoundCalls<'_> {
        *self.0.lock() = Some(Bound { calls, executed });
        BoundCalls(self)
    }
}

#[clippy::has_significant_drop]
struct BoundCalls<'session>(&'session Calls);

impl Drop for BoundCalls<'_> {
    fn drop(&mut self) {
        let _calls_guard = self.0.0.lock().take();
    }
}

impl RelationPlanner for Calls {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let (name, alias, function) =
            if let Some((name, _, alias)) = arguments::table_function(&relation) {
                (name, alias, true)
            } else if let Some(arguments::TableName { name, alias, arguments: _, version: _ }) =
                arguments::named_table(&relation)
            {
                (name, alias, false)
            } else {
                return Ok(RelationPlanning::Original(Box::new(relation)));
            };
        let statement = self.0.lock();
        let Some(call) = statement.as_ref().and_then(|bound| {
            bound.calls.iter().find(|call| call.locations.contains(&name.span().start))
        }) else {
            if arguments::named_table(&relation).is_some_and(|table| table.version.is_some()) {
                return Err(DataFusionError::Plan(format!(
                    "versioned relation {name} cannot be used in subqueries inside bound constants"
                )));
            }
            if let Some(bound) = statement.as_ref()
                && !function
                && let Some(plan) = discovery::described(
                    &context.object_name_to_table_reference(name.clone())?,
                    context.context_provider(),
                    bound.executed,
                )?
            {
                let planned = PlannedRelation::new(plan, alias.cloned());
                return Ok(RelationPlanning::Planned(Box::new(planned)));
            }
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        let source = match &call.table {
            Some(table) => provider_as_source(Arc::clone(table)),
            None => context.context_provider().get_table_function_source(
                call.name.table(),
                call.args.iter().cloned().map(|value| Expr::Literal(value, None)).collect(),
            )?,
        };
        let reference = if function {
            TableReference::bare(format!("{}()", call.name.table()))
        } else {
            call.name.clone()
        };
        let plan = LogicalPlanBuilder::scan(reference, source, None)?.build()?;
        let aliases = alias.filter(|_| call.body).and_then(|alias| body_alias(alias, &plan));
        let alias = aliases.or_else(|| alias.cloned());
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias))))
    }
}

/// Keeps the aliases in their authored positions when the view omits unused outcome columns.
fn body_alias(alias: &TableAlias, plan: &LogicalPlan) -> Option<TableAlias> {
    let names = &arguments::EXTRINSIC_COLUMNS;
    if alias.columns.len() != names.len() || plan.schema().fields().len() == names.len() {
        return None;
    }
    let mut distinct = BTreeSet::new();
    if !alias.columns.iter().all(|column| distinct.insert(&column.name.value)) {
        return None;
    }
    let mut columns = Vec::new();
    for field in plan.schema().fields() {
        let position = names.iter().position(|name| *name == field.name())?;
        columns.push(alias.columns.get(position)?.clone());
    }
    let mut projected = alias.clone();
    projected.columns = columns;
    Some(projected)
}

#[derive(Debug)]
struct Catalogs {
    base: Arc<dyn CatalogProviderList>,
    selected: BTreeMap<Arc<str>, Arc<dyn CatalogProvider>>,
}

impl CatalogProviderList for Catalogs {
    fn register_catalog(
        &self,
        name: String,
        catalog: Arc<dyn CatalogProvider>,
    ) -> Option<Arc<dyn CatalogProvider>> {
        self.base.register_catalog(name, catalog)
    }

    fn catalog_names(&self) -> Vec<String> {
        self.base.catalog_names()
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
        if let Some(catalog) = self.selected.get(name) {
            return Some(Arc::clone(catalog));
        }
        self.base.catalog(name)
    }
}

type Relations = Arc<[(datafusion::common::ResolvedTableReference, Arc<dyn TableProvider>)]>;

#[derive(Debug)]
struct Catalog {
    base: Arc<dyn CatalogProvider>,
    name: Arc<str>,
    relations: Option<Relations>,
    hidden: Option<Arc<BTreeSet<datafusion::common::ResolvedTableReference>>>,
    body: Option<Arc<dyn TableProvider>>,
    options: Arc<ConfigOptions>,
}

impl CatalogProvider for Catalog {
    fn schema_names(&self) -> Vec<String> {
        self.base.schema_names()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        let base = self.base.schema(name)?;
        let tables: Vec<_> = self
            .relations
            .iter()
            .flat_map(|relations| relations.iter())
            .filter(|(key, _)| key.catalog == self.name && key.schema.as_ref() == name)
            .map(|(key, table)| (Arc::clone(&key.table), Arc::clone(table)))
            .collect();
        let hidden: BTreeSet<_> = self
            .hidden
            .iter()
            .flat_map(|hidden| hidden.iter())
            .filter(|key| key.catalog == self.name && key.schema.as_ref() == name)
            .map(|key| Arc::clone(&key.table))
            .collect();
        let body =
            if name == self.options.catalog.default_schema { self.body.clone() } else { None };
        if tables.is_empty() && hidden.is_empty() && body.is_none() {
            Some(base)
        } else {
            Some(Arc::new(Schema { base, tables, hidden, body }))
        }
    }
}

#[derive(Debug)]
struct Schema {
    base: Arc<dyn SchemaProvider>,
    tables: Vec<(Arc<str>, Arc<dyn TableProvider>)>,
    hidden: BTreeSet<Arc<str>>,
    body: Option<Arc<dyn TableProvider>>,
}

impl SchemaProvider for Schema {
    fn owner_name(&self) -> Option<&str> {
        self.base.owner_name()
    }

    fn table_names(&self) -> Vec<String> {
        self.base.table_names()
    }

    fn table<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Arc<dyn TableProvider>>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        if name == "extrinsics"
            && let Some(body) = &self.body
        {
            return Box::pin(core::future::ready(Ok(Some(Arc::clone(body)))));
        }
        if let Some((_, table)) = self.tables.iter().find(|(key, _)| key.as_ref() == name) {
            return Box::pin(core::future::ready(Ok(Some(Arc::clone(table)))));
        }
        if self.hidden.contains(name) {
            return Box::pin(core::future::ready(Ok(None)));
        }
        self.base.table(name)
    }

    fn table_type<'schema: 'async_trait, 'name: 'async_trait, 'async_trait>(
        &'schema self,
        name: &'name str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<TableType>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        self.base.table_type(name)
    }

    fn table_exist(&self, name: &str) -> bool {
        self.base.table_exist(name)
    }
}
