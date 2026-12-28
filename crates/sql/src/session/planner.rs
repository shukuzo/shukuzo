use core::ops::ControlFlow;
use std::collections::{BTreeMap, btree_map};
use std::sync::Arc;

use arrow::datatypes::FieldRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{
    Transformed, TreeNode as _, TreeNodeRecursion, TreeNodeVisitor,
};
use datafusion::common::{
    DFSchema, DFSchemaRef, DataFusionError, ParamValues, Result, ScalarValue, TableReference,
};
use datafusion::datasource;
use datafusion::execution::SessionState;
use datafusion::execution::context::SQLOptions;
use datafusion::logical_expr::expr_rewriter::FunctionRewrite;
use datafusion::logical_expr::planner::{
    PlannedRelation, RelationPlanner, RelationPlannerContext, RelationPlanning, TypePlanner,
};
use datafusion::logical_expr::{
    Expr, ExprSchemable as _, LogicalPlan, LogicalPlanBuilder, MaterializedCte, MaterializedCteId,
    MaterializedCtePlan, MaterializedCteScan, PlanType, Projection, ToStringifiedPlan as _, Union,
};
use datafusion::optimizer::analyzer::AnalyzerRule;
use datafusion::optimizer::analyzer::function_rewrite::ApplyFunctionRewrites;
use datafusion::sql::parser;
use datafusion::sql::sqlparser::ast::{
    self, DescribeAlias, FunctionArg, FunctionArgExpr, ObjectName, TableAlias, TableFactor,
    TableVersion, Value, ValueWithSpan,
};
use shukuzo_kernel::limits::Depth;

use crate::block::time;
use crate::session::{discovery, exported};
use crate::tables::{Catalog, Statement};
use crate::{error, relation};

/// Maximum nesting of materialized CTEs restated after a late expression rewrite.
const PLAN_DEPTH: Depth = Depth(256);

/// Applies a native expression rewrite when the plan contains its expression shape.
#[derive(Debug)]
pub(crate) struct Rewrite {
    native: ApplyFunctionRewrites,
    needed: fn(&Expr) -> bool,
    /// Whether the steps above a change are to be stated anew.
    last: bool,
}

impl Rewrite {
    pub(crate) fn new(
        rewrite: Arc<dyn FunctionRewrite + Send + Sync>,
        needed: fn(&Expr) -> bool,
    ) -> Self {
        Self { native: ApplyFunctionRewrites::new(vec![rewrite]), needed, last: false }
    }

    /// A rewrite after the engine's coercion, which states the steps above those before it anew.
    pub(crate) fn last(
        rewrite: Arc<dyn FunctionRewrite + Send + Sync>,
        needed: fn(&Expr) -> bool,
    ) -> Self {
        Self { native: ApplyFunctionRewrites::new(vec![rewrite]), needed, last: true }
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
        if found != TreeNodeRecursion::Stop {
            return Ok(plan);
        }
        let plan = self.native.analyze(plan, config)?;
        if !self.last {
            return Ok(plan);
        }
        restate(plan, PLAN_DEPTH)
    }
}

fn restate(plan: LogicalPlan, depth: Depth) -> Result<LogicalPlan> {
    let restated =
        plan.transform_down_up_with_subqueries(|node| restate_cte(node, depth), restate_node);
    Ok(restated?.data)
}

fn restate_cte(node: LogicalPlan, depth: Depth) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(cte)) = node else {
        return Ok(Transformed::no(node));
    };
    let Some(below) = depth.descend() else {
        return Err(DataFusionError::Plan(String::from("plan nesting limit exceeded")));
    };
    let body = restate(Arc::unwrap_or_clone(cte.cte), below)?;
    let continuation = Arc::unwrap_or_clone(cte.continuation)
        .transform_down_with_subqueries(|child| restate_scan(child, cte.id, body.schema()))?
        .data;
    let continuation = restate(continuation, below)?;
    let updated = MaterializedCte {
        id: cte.id,
        name: cte.name,
        cte: Arc::new(body),
        continuation: Arc::new(continuation),
    };
    Ok(Transformed::new(
        LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(updated)),
        true,
        TreeNodeRecursion::Jump,
    ))
}

fn restate_scan(
    node: LogicalPlan,
    id: MaterializedCteId,
    body_schema: &DFSchemaRef,
) -> Result<Transformed<LogicalPlan>> {
    if let LogicalPlan::MaterializedCte(MaterializedCtePlan::Cte(nested)) = &node
        && nested.id == id
    {
        return Ok(Transformed::new(node, false, TreeNodeRecursion::Jump));
    }
    let LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan)) = node else {
        return Ok(Transformed::no(node));
    };
    if scan.id != id || scan.schema.inner() == body_schema.inner() {
        return Ok(Transformed::no(LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(scan))));
    }
    let qualifiers = scan.schema.iter().map(|(qualifier, _)| qualifier.cloned()).collect();
    let schema = DFSchema::from_field_specific_qualified_schema(qualifiers, body_schema.inner())?
        .with_functional_dependencies(body_schema.functional_dependencies().clone())?;
    let updated = MaterializedCteScan { id: scan.id, name: scan.name, schema: Arc::new(schema) };
    Ok(Transformed::yes(LogicalPlan::MaterializedCte(MaterializedCtePlan::Scan(updated))))
}

fn restate_node(node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    // `recompute_schema` keeps a union's schema.
    let restated = if let LogicalPlan::Union(union) = node {
        Union::try_new_with_loose_types(union.inputs).map(LogicalPlan::Union)
    } else {
        node.recompute_schema()
    };
    restated.map(Transformed::yes)
}

/// Only the statement result crosses the Arrow interface. Leave the engine's
/// internal expressions and coercions intact.
#[derive(Debug)]
pub(crate) struct Offsets;

impl AnalyzerRule for Offsets {
    fn name(&self) -> &str {
        "result_offsets"
    }

    fn analyze(&self, plan: LogicalPlan, _: &ConfigOptions) -> Result<LogicalPlan> {
        let result = if matches!(plan, LogicalPlan::Explain(_) | LogicalPlan::Analyze(_)) {
            plan.map_children(project)?
        } else {
            project(plan)?
        };
        Ok(result.data)
    }
}

fn project(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let schema = plan.schema();
    let mut expressions = Vec::new();
    for (index, (qualifier, field)) in schema.iter().enumerate() {
        let target = exported::offset_type(field.data_type());
        if target != *field.data_type() {
            if expressions.is_empty() {
                expressions.reserve(schema.fields().len());
                expressions.extend(schema.iter().take(index).map(Expr::from));
            }
            let cast = Expr::from((qualifier, field)).cast_to(&target, schema)?;
            expressions.push(cast.alias_qualified(qualifier.cloned(), field.name()));
        } else if !expressions.is_empty() {
            expressions.push(Expr::from((qualifier, field)));
        }
    }
    if expressions.is_empty() {
        return Ok(Transformed::no(plan));
    }
    let projection = Projection::try_new(expressions, Arc::new(plan))?;
    Ok(Transformed::yes(LogicalPlan::Projection(projection)))
}

/// Plans `VERSION AS OF` and `TIMESTAMP AS OF`.
#[derive(Debug, Default)]
pub(crate) struct VersionPlanner(parking_lot::Mutex<Option<Arc<Statement>>>);

impl VersionPlanner {
    pub(crate) fn bind(&self, statement: Arc<Statement>) {
        *self.0.lock() = Some(statement);
    }

    pub(crate) fn clear(&self) {
        *self.0.lock() = None;
    }

    pub(crate) fn statement(&self) -> Option<Arc<Statement>> {
        self.0.lock().clone()
    }
}

impl TypePlanner for VersionPlanner {
    fn plan_type_field(&self, sql_type: &ast::DataType) -> Result<Option<FieldRef>> {
        // The parser cannot produce a custom type with an empty object name.
        if let ast::DataType::Custom(name, args) = sql_type
            && name.0.is_empty()
            && let [id] = args.as_slice()
        {
            let statement = self.statement().expect("parameter types belong to a bound statement");
            let bound = statement.parameters.get_placeholders_with_values(id)?;
            let mut field =
                arrow::datatypes::Field::new(id, bound.value.data_type(), bound.value.is_null());
            if let Some(metadata) = bound.metadata {
                field = metadata.add_to_field(field);
            }
            return Ok(Some(Arc::new(field)));
        }
        Ok(None)
    }
}

pub(crate) async fn plan(
    state: &SessionState,
    statement: parser::Statement,
    count: usize,
) -> Result<(LogicalPlan, Read)> {
    let (statement, read) = if let parser::Statement::Explain(mut explain) = statement {
        let (inner, read) = prepare(*explain.statement, count);
        *explain.statement = inner;
        (parser::Statement::Explain(explain), read)
    } else {
        prepare(statement, count)
    };
    Ok((state.statement_to_plan(statement).await?, read))
}

fn prepare(statement: parser::Statement, count: usize) -> (parser::Statement, Read) {
    let parser::Statement::Statement(sql) = statement else {
        return (statement, Read { prepared: false, describe: false });
    };
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "only DESCRIBE of a query freezes its schema"
    )]
    let (sql, describe) = match *sql {
        ast::Statement::Explain {
            describe_alias: DescribeAlias::Describe | DescribeAlias::Desc,
            statement: query,
            analyze: _,
            verbose: _,
            query_plan: _,
            estimate: _,
            format: _,
            options: _,
        } if matches!(*query, ast::Statement::Query(_)) => (query, true),
        _ => (sql, false),
    };
    if count == 0 {
        return (parser::Statement::Statement(sql), Read { prepared: false, describe });
    }
    let data_types = (1..=count)
        .map(|index| ast::DataType::Custom(ObjectName(Vec::new()), vec![format!("${index}")]))
        .collect();
    let prepare = ast::Statement::Prepare { name: ast::Ident::new(""), data_types, statement: sql };
    (parser::Statement::Statement(Box::new(prepare)), Read { prepared: true, describe })
}

#[derive(Default)]
pub(crate) struct ParameterFields {
    pub count: usize,
    pub inferred: BTreeMap<usize, FieldRef>,
}

impl TreeNodeVisitor<'_> for ParameterFields {
    type Node = LogicalPlan;

    fn f_up(&mut self, plan: &LogicalPlan) -> Result<TreeNodeRecursion> {
        let _ = plan.apply_subqueries(|subquery| subquery.visit(self))?;
        plan.apply_expressions(|expression| expression.apply(|expr| self.record(expr)))
    }
}

impl ParameterFields {
    fn record(&mut self, expr: &Expr) -> Result<TreeNodeRecursion> {
        let Expr::Placeholder(parameter) = expr else { return Ok(TreeNodeRecursion::Continue) };
        let id = &parameter.id;
        let Some(ordinal) = id.strip_prefix('$').and_then(|digits| digits.parse::<usize>().ok())
        else {
            return Err(DataFusionError::Plan(format!("Unknown placeholder: {id}")));
        };
        self.count = self.count.max(ordinal);
        if let Some(field) = &parameter.field
            && !field.data_type().is_null()
            && let btree_map::Entry::Vacant(slot) = self.inferred.entry(ordinal)
        {
            let _ = slot.insert(exported::offset_field(field));
        }
        Ok(TreeNodeRecursion::Continue)
    }
}

/// The query takes its bound values before its schema or plan is shown.
pub(crate) struct Read {
    prepared: bool,
    describe: bool,
}

impl Read {
    pub(crate) fn bind(
        self,
        plan: LogicalPlan,
        parameters: Option<&ParamValues>,
        discover: Option<(&SessionState, Option<&Arc<crate::call::Listing>>)>,
    ) -> Result<LogicalPlan> {
        if let LogicalPlan::Explain(mut explain) = plan {
            let query = self.query(Arc::unwrap_or_clone(explain.plan), parameters, discover)?;
            if self.prepared || self.describe {
                explain.stringified_plans =
                    vec![query.to_stringified(PlanType::InitialLogicalPlan)];
            }
            explain.plan = Arc::new(query);
            return Ok(LogicalPlan::Explain(explain));
        }
        if let LogicalPlan::Analyze(mut analyze) = plan {
            let query = self.query(Arc::unwrap_or_clone(analyze.input), parameters, discover)?;
            analyze.input = Arc::new(query);
            return Ok(LogicalPlan::Analyze(analyze));
        }
        self.query(plan, parameters, discover)
    }

    fn query(
        &self,
        mut plan: LogicalPlan,
        parameters: Option<&ParamValues>,
        discover: Option<(&SessionState, Option<&Arc<crate::call::Listing>>)>,
    ) -> Result<LogicalPlan> {
        if self.prepared {
            let LogicalPlan::Statement(datafusion::logical_expr::Statement::Prepare(prepare)) =
                plan
            else {
                unreachable!("the planner wraps the query in PREPARE");
            };
            plan = Arc::unwrap_or_clone(prepare.input);
        }
        plan = discovery::prune(plan, discover)?;
        SQLOptions::new()
            .with_allow_ddl(false)
            .with_allow_dml(false)
            .with_allow_statements(false)
            .verify_plan(&plan)?;
        if let Some(parameters) = parameters {
            plan = plan.replace_params_with_values(parameters)?;
        }
        if self.describe {
            return LogicalPlanBuilder::describe(exported::offsets(plan.schema().as_arrow()))?
                .build();
        }
        Ok(plan)
    }
}

impl RelationPlanner for VersionPlanner {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let Some(statement) = self.statement() else {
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
                    statement.client.open().head.number,
                )?;
            }
            if entry.catalog().is_none_or(|owner| {
                owner == catalog.default_catalog || owner == Catalog::Changes.name()
            }) && entry.schema().is_some_and(|schema| {
                schema != catalog.default_schema && schema != "information_schema"
            }) && provider.get_table_source(entry.clone()).is_err()
            {
                let head = statement.client.open().head.number;
                let _ = statement.storage_declarations(&entry, head)?.point(&entry, head)?;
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
    let account = if matches!(argument, ast::Expr::Subquery(_)) {
        None
    } else {
        plan_expr(statement, argument, context)?
    };
    let Some(account) = account else {
        return Err(DataFusionError::Plan(String::from(
            "table-function arguments must be bound constants",
        )));
    };
    let account = Expr::Literal(account, None);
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
    let head = statement.client.open().head.number;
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
        (None, None) => statement.point_provider(&reference, block)?,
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
    let head = statement.client.open().head.number;
    if !matches!(
        expression,
        ast::Expr::Value(ValueWithSpan {
            value: Value::Number(_, _) | Value::Placeholder(_),
            span: _,
        })
    ) {
        return Err(invalid_block_version(format!("{expression}"), head));
    }
    let value = plan_expr(statement, expression, context)?;
    match value.as_ref().map(relation::block_number) {
        Some(Ok(block)) => Ok(block),
        _ => {
            let written = if let Some(value) = value
                && matches!(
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

pub(crate) fn invalid_block_version(written: String, head: u32) -> DataFusionError {
    DataFusionError::External(Box::new(error::SqlError::MalformedVersion { written, head }))
}

fn time_version(
    statement: &Statement,
    expression: &ast::Expr,
    context: &mut dyn RelationPlannerContext,
) -> Result<u32> {
    let reads = ast::visit_expressions(expression, |part| {
        if matches!(
            part,
            ast::Expr::Identifier(_)
                | ast::Expr::CompoundIdentifier(_)
                | ast::Expr::Subquery(_)
                | ast::Expr::Exists { subquery: _, negated: _ }
                | ast::Expr::InSubquery { expr: _, subquery: _, negated: _ }
        ) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    });
    let value = if reads.is_break() { None } else { plan_expr(statement, expression, context)? };
    let Some(instant) = value.as_ref().and_then(time::value_nanos) else {
        return Err(invalid_time_version(expression));
    };
    let blocks = statement
        .client
        .resolve(vec![(instant, format!("TIMESTAMP AS OF {expression}"))])
        .map_err(crate::boundary::Failure::into_error)?;
    let [block] = blocks.as_slice() else {
        return Err(crate::boundary::Failure::Malformed.into_error());
    };
    Ok(*block)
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
) -> Result<Option<ScalarValue>> {
    let expr = context.sql_to_expr(expression.clone(), &DFSchema::empty())?;
    let resolved = relation::resolve_placeholders(expr, &statement.parameters)?;
    let options = Arc::new(context.context_provider().options().clone());
    relation::simplified(&options, statement.started, resolved)
}
