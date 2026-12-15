use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result, ScalarValue, TableReference};
use datafusion::datasource;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::sql::sqlparser::ast::{
    self, FunctionArg, FunctionArgExpr, FunctionArgOperator, ObjectName, TableAlias, TableFactor,
    TableVersion, Value, ValueWithSpan,
};

use crate::block::time;
use crate::tables::Statement;
use crate::{error, relation};

const CHANGES_NAMED: &[&str] = &["source", "block_start", "block_end"];
const INDEXED_NAMED: &[&str] = &["type_path", "value", "block_start", "block_end"];
const CALL_NAMED: &[&str] = &["block", "block_start", "block_end", "timestamp"];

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

/// Plans `VERSION AS OF`, `TIMESTAMP AS OF`, bare-name checks on table functions, and named
/// arguments (`name => value`), leaving positional table functions and ordinary relations to
/// stock `DataFusion`.
#[derive(Debug, Default)]
pub(crate) struct VersionPlanner(parking_lot::Mutex<Option<Arc<Statement>>>);

impl VersionPlanner {
    pub(crate) fn bind(&self, statement: Arc<Statement>) -> BoundStatement<'_> {
        *self.0.lock() = Some(statement);
        BoundStatement(self)
    }
}

#[clippy::has_significant_drop]
pub(crate) struct BoundStatement<'session>(&'session VersionPlanner);

impl Drop for BoundStatement<'_> {
    fn drop(&mut self) {
        let _ = self.0.0.lock().take();
    }
}

impl RelationPlanner for VersionPlanner {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let statement = self.0.lock().clone();
        let Some(statement) = statement else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        if let Some((name, args, alias)) = table_function(&relation) {
            return plan_function(&statement, name, args, alias, &relation, context);
        }
        if let TableFactor::Table {
            name,
            alias,
            args: None,
            with_hints: _,
            version: Some(version),
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = &relation
        {
            return plan_version(&statement, name, version, alias.as_ref(), context);
        }
        if let TableFactor::Table {
            name,
            alias: _,
            args: Some(_),
            with_hints: _,
            version: Some(_),
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = &relation
        {
            return Err(DataFusionError::Plan(format!(
                "unsupported table version on {name}: this relation has no block coordinate"
            )));
        }
        if let TableFactor::Table {
            name,
            alias: _,
            args: None,
            with_hints: _,
            version: None,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = &relation
        {
            check_missing_point_table(&statement, name, context)?;
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
}

fn check_missing_point_table(
    statement: &Statement,
    name: &ObjectName,
    context: &dyn RelationPlannerContext,
) -> Result<()> {
    let reference = context.object_name_to_table_reference(name.clone())?;
    let catalog = &context.context_provider().options().catalog;
    let is_local =
        reference.catalog().is_none_or(|catalog_name| catalog_name == catalog.default_catalog);
    let is_point = is_local
        && reference.schema().is_some_and(|schema_name| {
            schema_name != catalog.default_schema && schema_name != "information_schema"
        });
    if is_point && context.context_provider().get_table_source(reference.clone()).is_err() {
        let entry = TableReference::partial(reference.schema().unwrap_or(""), reference.table());
        let head = statement.tables.head.header().number;
        let mut charge = statement.declaration_charge()?;
        let _ = statement.storage_declarations(&entry, head)?.point(&entry, head, &mut charge)?;
        return Err(error::declared::unknown_storage(&entry));
    }
    Ok(())
}

fn table_function(
    relation: &TableFactor,
) -> Option<(&ObjectName, &[FunctionArg], Option<&TableAlias>)> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match relation {
        TableFactor::Table {
            name,
            alias,
            args: Some(args),
            with_hints: _,
            version: None,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } => Some((name, &args.args, alias.as_ref())),
        TableFactor::Function { lateral: _, name, args, with_ordinality: _, alias } => {
            Some((name, args, alias.as_ref()))
        }
        _ => None,
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CallForm {
    Relation,
    RuntimeCall,
}

fn plan_function(
    statement: &Statement,
    name: &ObjectName,
    args: &[FunctionArg],
    alias: Option<&TableAlias>,
    relation: &TableFactor,
    context: &mut dyn RelationPlannerContext,
) -> Result<RelationPlanning> {
    let [part] = name.0.as_slice() else {
        return Err(DataFusionError::Plan(format!(
            "table function {name} must use a bare name; pass a storage entry as source text"
        )));
    };
    let Some(ident) = part.as_ident() else {
        return Err(DataFusionError::Plan(format!("invalid table function {name}")));
    };
    let bound = match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    };
    let (names, form) = match bound.as_str() {
        "table_changes" => (CHANGES_NAMED, CallForm::Relation),
        "events" | "index" => (INDEXED_NAMED, CallForm::Relation),
        "runtime_call" | "view_function" => {
            if statement.executor.is_none() {
                return Err(DataFusionError::Plan(format!("table function '{bound}' not found")));
            }
            (CALL_NAMED, CallForm::RuntimeCall)
        }
        _ => {
            return plan_builtin_function(ident, &bound, args, alias, relation, context);
        }
    };
    if args.iter().any(|argument| {
        matches!(
            argument,
            FunctionArg::Unnamed(FunctionArgExpr::Expr(ast::Expr::Subquery(_)))
                | FunctionArg::Named {
                    name: _,
                    arg: FunctionArgExpr::Expr(ast::Expr::Subquery(_)),
                    operator: _,
                }
        )
    }) {
        return Err(DataFusionError::Plan(String::from(
            "table-function arguments must be bound constants",
        )));
    }
    let exprs = bind_arguments(statement, &bound, names, form, args, context)?;
    if bound == "events" {
        let written = format!(
            "{name}({})",
            args.iter().map(|argument| format!("{argument}")).collect::<Vec<_>>().join(", ")
        );
        *statement.event_written.lock() = Some(written.into_boxed_str());
    }
    let source = context.context_provider().get_table_function_source(&bound, exprs);
    if bound == "events" {
        let _ = statement.event_written.lock().take();
    }
    let source = source?;
    let reference = TableReference::bare(format!("{bound}()"));
    let plan = LogicalPlanBuilder::scan(reference, source, None)?.build()?;
    Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias.cloned()))))
}

fn plan_builtin_function(
    ident: &ast::Ident,
    bound: &str,
    args: &[FunctionArg],
    alias: Option<&TableAlias>,
    relation: &TableFactor,
    context: &mut dyn RelationPlannerContext,
) -> Result<RelationPlanning> {
    if ident.quote_style.is_some() || ident.value != bound {
        let mut exprs = Vec::with_capacity(args.len());
        for argument in args {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "only unnamed expression arguments bind to builtin table functions"
            )]
            match argument {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    exprs.push(context.sql_to_expr(expr.clone(), &DFSchema::empty())?);
                }
                _ => {
                    return Err(DataFusionError::Plan(format!(
                        "Unsupported function argument: {argument}"
                    )));
                }
            }
        }
        let source = context.context_provider().get_table_function_source(bound, exprs)?;
        let reference = TableReference::bare(format!("{bound}()"));
        let plan = LogicalPlanBuilder::scan(reference, source, None)?.build()?;
        return Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias.cloned()))));
    }
    Ok(RelationPlanning::Original(Box::new(relation.clone())))
}

fn bind_arguments(
    statement: &Statement,
    name: &str,
    names: &[&str],
    form: CallForm,
    args: &[FunctionArg],
    context: &mut dyn RelationPlannerContext,
) -> Result<Vec<Expr>> {
    let mut positional = Vec::with_capacity(args.len());
    let mut named: BTreeMap<usize, Expr> = BTreeMap::new();
    for argument in args {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "the binder accepts expression arguments with the named argument arrow"
        )]
        match argument {
            FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) if named.is_empty() => {
                positional.push(plan_expr(statement, expr, context)?);
            }
            FunctionArg::Named {
                name: arg_name,
                arg: FunctionArgExpr::Expr(expr),
                operator: FunctionArgOperator::RightArrow,
            } => {
                let is_time = form == CallForm::RuntimeCall && arg_name.value == "timestamp";
                let parameter = if is_time { "block" } else { arg_name.value.as_str() };
                let Some(position) = names.iter().position(|candidate| *candidate == parameter)
                else {
                    return Err(DataFusionError::Plan(format!(
                        "unknown argument {arg_name} for {name}"
                    )));
                };
                if (form == CallForm::Relation && position < positional.len())
                    || named.contains_key(&position)
                {
                    return Err(DataFusionError::Plan(format!(
                        "repeated argument {arg_name} for {name}"
                    )));
                }
                let value = if is_time {
                    datafusion::logical_expr::lit(at_time(
                        statement,
                        expr,
                        "timestamp =>",
                        context,
                    )?)
                } else {
                    plan_expr(statement, expr, context)?
                };
                let _ = named.insert(position, value);
            }
            _ => {
                return Err(DataFusionError::Plan(format!(
                    "Unsupported function argument: {argument}"
                )));
            }
        }
    }
    if form == CallForm::RuntimeCall {
        bind_call_blocks(name, &mut named, &mut positional, context)?;
        return Ok(positional);
    }
    for (position, value) in named {
        if position != positional.len() {
            let missing =
                names.get(positional.len()).expect("an omitted argument precedes a named one");
            return Err(DataFusionError::Plan(format!("missing argument {missing} for {name}")));
        }
        positional.push(value);
    }
    Ok(positional)
}

fn bind_call_blocks(
    name: &str,
    named: &mut BTreeMap<usize, Expr>,
    positional: &mut Vec<Expr>,
    context: &dyn RelationPlannerContext,
) -> Result<()> {
    let options = Arc::new(context.context_provider().options().clone());
    for (position, argument) in
        CALL_NAMED.iter().take_while(|argument| **argument != "timestamp").enumerate()
    {
        let block = match named.remove(&position) {
            Some(expr) => {
                let values = relation::simplified(&options, vec![expr])?;
                let [value] = values.as_slice() else {
                    return Err(DataFusionError::Internal(String::from(
                        "argument simplification lost its value",
                    )));
                };
                let parsed = relation::block_number(value)
                    .map_err(|failure| failure.context(format!("invalid {argument} for {name}")))?;
                Some(parsed)
            }
            None => None,
        };
        positional.push(Expr::Literal(ScalarValue::UInt32(block), None));
    }
    Ok(())
}

fn plan_version(
    statement: &Statement,
    name: &ObjectName,
    version: &TableVersion,
    alias: Option<&TableAlias>,
    context: &mut dyn RelationPlannerContext,
) -> Result<RelationPlanning> {
    let reference = context.object_name_to_table_reference(name.clone())?;
    let catalog = &context.context_provider().options().catalog;
    let is_local =
        reference.catalog().is_none_or(|catalog_name| catalog_name == catalog.default_catalog);
    let fixed_name = if is_local
        && reference.schema().is_none_or(|schema_name| schema_name == catalog.default_schema)
        && matches!(reference.table(), "blocks" | "events" | "extrinsics")
    {
        Some(reference.table())
    } else {
        None
    };
    let is_point = is_local
        && reference.schema().is_some_and(|schema_name| {
            schema_name != catalog.default_schema && schema_name != "information_schema"
        });
    if fixed_name.is_none() && !is_point {
        return Err(DataFusionError::Plan(format!(
            "unsupported table version on {name}: this relation has no block coordinate"
        )));
    }
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only two parser versions are SQL storage versions"
    )]
    let block = match version {
        TableVersion::VersionAsOf(expression) => block_version(statement, expression, context)?,
        TableVersion::TimestampAsOf(expression) => time_version(statement, expression, context)?,
        _ => {
            return Err(DataFusionError::Plan(format!(
                "unsupported table version on {name}: {version}"
            )));
        }
    };
    let provider = match fixed_name {
        Some(fixed) => statement.fixed_version_provider(fixed, block)?,
        None => statement.point_provider(reference.clone(), block)?,
    };
    let plan = LogicalPlanBuilder::scan(reference, datasource::provider_as_source(provider), None)?
        .build()?;
    Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(plan, alias.cloned()))))
}

fn block_version(
    statement: &Statement,
    expression: &ast::Expr,
    context: &mut dyn RelationPlannerContext,
) -> Result<u32> {
    let head = statement.tables.head.header().number;
    if !matches!(
        expression,
        ast::Expr::Value(ValueWithSpan {
            value: Value::Number(_, _) | Value::Placeholder(_),
            span: _,
        })
    ) {
        return Err(invalid_block_version(format!("{expression}"), head));
    }
    let expr = plan_expr(statement, expression, context)?;
    let options = Arc::new(context.context_provider().options().clone());
    let values = relation::simplified(&options, vec![expr])?;
    let [value] = values.as_slice() else {
        return Err(DataFusionError::Internal(String::from(
            "version simplification lost its value",
        )));
    };
    match relation::block_number(value) {
        Ok(block) => Ok(block),
        Err(_failure) => {
            let written = if matches!(
                expression,
                ast::Expr::Value(ValueWithSpan { value: Value::Placeholder(_), span: _ })
            ) {
                format!("{value}")
            } else {
                format!("{expression}")
            };
            Err(invalid_block_version(written, head))
        }
    }
}

fn invalid_block_version(written: String, head: u32) -> DataFusionError {
    DataFusionError::External(Box::new(error::SqlError::MalformedVersion { written, head }))
}

fn time_version(
    statement: &Statement,
    expression: &ast::Expr,
    context: &mut dyn RelationPlannerContext,
) -> Result<u32> {
    let allowed = matches!(
        expression,
        ast::Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(_) | Value::Placeholder(_),
            span: _,
        })
    ) || matches!(
        expression,
        ast::Expr::TypedString(typed) if matches!(typed.data_type, ast::DataType::Timestamp(_, _))
    );
    if !allowed {
        return Err(invalid_time_version(expression));
    }
    at_time(statement, expression, "TIMESTAMP AS OF", context)
}

fn at_time(
    statement: &Statement,
    expression: &ast::Expr,
    written: &str,
    context: &mut dyn RelationPlannerContext,
) -> Result<u32> {
    let expr = plan_expr(statement, expression, context)?;
    let options = Arc::new(context.context_provider().options().clone());
    let values = relation::simplified(&options, vec![expr])?;
    let [value] = values.as_slice() else { return Err(invalid_time_version(expression)) };
    let Some(instant) = time::value(value) else { return Err(invalid_time_version(expression)) };
    let clock = statement.view.clock().map_err(error::external("timestamp"))?;
    let head = statement.tables.head.header().number;
    time::resolve(&clock, head, instant, &format!("{written} {expression}"))
}

fn invalid_time_version(expression: &ast::Expr) -> DataFusionError {
    DataFusionError::External(Box::new(error::SqlError::MalformedTime {
        written: format!("{expression}"),
    }))
}

fn plan_expr(
    statement: &Statement,
    expression: &ast::Expr,
    context: &mut dyn RelationPlannerContext,
) -> Result<Expr> {
    let expr = context.sql_to_expr(expression.clone(), &DFSchema::empty())?;
    let resolved = relation::resolve_placeholders(expr, &statement.parameters)?;
    let options = Arc::new(context.context_provider().options().clone());
    let values = relation::simplified(&options, vec![resolved])?;
    let [value] = values.as_slice() else {
        return Err(DataFusionError::Internal(String::from(
            "argument simplification lost its value",
        )));
    };
    Ok(Expr::Literal(value.clone(), None))
}
