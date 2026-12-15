use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
use datafusion::common::{DFSchema, DataFusionError, Result, TableReference};
use datafusion::datasource;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning,
};
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::sql::sqlparser::ast::{
    self, FunctionArg, FunctionArgExpr, ObjectName, TableAlias, TableFactor, TableVersion, Value,
    ValueWithSpan,
};

use crate::block::time;
use crate::tables::{Catalog, Statement};
use crate::{error, relation};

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

/// Plans `VERSION AS OF` and `TIMESTAMP AS OF`.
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
        let TableFactor::Table {
            name,
            alias,
            args,
            version,
            with_hints: _,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = &relation
        else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        if let Some(version) = version {
            if args.is_some() {
                return Err(DataFusionError::Plan(format!(
                    "unsupported table version on {name}: this relation has no block coordinate"
                )));
            }
            return plan_version(&statement, name, version, alias.as_ref(), context);
        }
        if args.is_none() && name.0.len() > 1 {
            let entry = context.object_name_to_table_reference(name.clone())?;
            let provider = context.context_provider();
            let catalog = &provider.options().catalog;
            if let Some(family) = Catalog::arm(&entry)
                && provider.get_table_source(entry.clone()).is_err()
            {
                let _ = statement.arm_provider(
                    family,
                    entry.clone(),
                    statement.tables.head.header().number,
                )?;
            }
            if entry.catalog().is_none_or(|owner| {
                owner == catalog.default_catalog || owner == Catalog::Changes.name()
            }) && entry.schema().is_some_and(|schema| {
                schema != catalog.default_schema && schema != "information_schema"
            }) && provider.get_table_source(entry.clone()).is_err()
            {
                let head = statement.tables.head.header().number;
                let mut charge = statement.declaration_charge()?;
                let _ = statement.storage_declarations(&entry, head)?.point(
                    &entry,
                    head,
                    &mut charge,
                )?;
            }
        }
        Ok(RelationPlanning::Original(Box::new(relation)))
    }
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

fn plan_function(
    statement: &Statement,
    name: &ObjectName,
    args: &[FunctionArg],
    alias: Option<&TableAlias>,
    relation: &TableFactor,
    context: &mut dyn RelationPlannerContext,
) -> Result<RelationPlanning> {
    let [part] = name.0.as_slice() else {
        return Err(DataFusionError::Plan(format!("table function {name} must use a bare name")));
    };
    let Some(ident) = part.as_ident() else {
        return Err(DataFusionError::Plan(format!("invalid table function {name}")));
    };
    let bound = match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    };
    if !crate::tables::FUNCTIONS.contains(&bound.as_str()) {
        return plan_builtin_function(ident, &bound, args, alias, relation, context);
    }
    let [FunctionArg::Unnamed(FunctionArgExpr::Expr(argument))] = args else {
        return Err(DataFusionError::Plan(format!("{name} takes one account")));
    };
    if matches!(argument, ast::Expr::Subquery(_)) {
        return Err(DataFusionError::Plan(String::from(
            "table-function arguments must be bound constants",
        )));
    }
    let account = plan_expr(statement, argument, context)?;
    let source = context.context_provider().get_table_function_source(&bound, vec![account])?;
    let reference = TableReference::bare(format!("{name}({argument})"));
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
        && matches!(reference.table(), "blocks" | "events" | "extrinsics" | "calls")
    {
        Some(reference.table())
    } else {
        None
    };
    let is_point = (is_local || reference.catalog() == Some(Catalog::Changes.name()))
        && reference.schema().is_some_and(|schema_name| {
            schema_name != catalog.default_schema && schema_name != "information_schema"
        });
    let arm = Catalog::arm(&reference);
    if fixed_name.is_none() && !is_point && arm.is_none() {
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
    let head = statement.tables.head.header().number;
    if block > head {
        return Err(DataFusionError::External(Box::new(error::SqlError::VersionTooLarge {
            relation: format!("{reference}"),
            block,
            head,
        })));
    }
    let provider = match (fixed_name, arm) {
        (Some(fixed), _) => statement.fixed_version_provider(fixed, block)?,
        (None, Some(family)) => statement.arm_provider(family, reference.clone(), block)?,
        (None, None) => statement.point_provider(reference.clone(), block)?,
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
