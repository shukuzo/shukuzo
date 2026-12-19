//! A query session inside one worker at one finalized block.

use core::ops::ControlFlow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use datafusion::catalog::CatalogProviderList;
use datafusion::common::metadata::ScalarAndMetadata;
use datafusion::common::tree_node::TreeNode as _;
use datafusion::common::{DataFusionError, ParamValues, TableReference};
use datafusion::execution::context::SessionConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::{SessionState, SessionStateDefaults, TaskContext};
use datafusion::logical_expr::planner::ExprPlanner;
use datafusion::logical_expr::{AggregateUDF, LogicalPlan};
use datafusion::physical_optimizer::PhysicalOptimizerRule as _;
use datafusion::physical_plan::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::sql::parser::{CopyToSource, CreateExternalTable, DFParserBuilder, Statement};
use datafusion::sql::planner::IdentNormalizer;
use datafusion::sql::sqlparser::ast::{self, DescribeAlias, Visit as _, Visitor};
use datafusion::sql::sqlparser::keywords::Keyword;
use datafusion::sql::sqlparser::parser::ParserError;
use datafusion::sql::sqlparser::tokenizer::{Token, TokenWithSpan, Tokenizer};
use futures::future::Either;
use futures::{StreamExt as _, TryFutureExt as _};
use shukuzo_core::memory::Charge;
use shukuzo_executor::Worker;
use shukuzo_store::code::declared::{Held, Kind};

use crate::boundary::Client;
use crate::call::Functions;
use crate::error::SqlError;
use crate::session::control::{Cost, StatementControl};
use crate::session::dialect::SqlDialect;
use crate::session::planner::ParameterFields;
use crate::session::requirements::EnsureRequirements;
use crate::{history, ss58, status, table, tables};

pub(crate) mod arithmetic;
pub(crate) mod control;
mod dialect;
pub(crate) mod discovery;
pub(crate) mod execution;
pub(crate) mod exported;
pub(crate) mod planner;
mod requirements;
#[cfg(test)]
pub(crate) mod tests;

/// Maximum distinct build keys pushed as an IN-list dynamic filter into probe scans.
const JOIN_INLIST_MAX_VALUES: usize = 8192;
/// Maximum byte budget for build-side IN-list dynamic filters pushed into probe scans.
const JOIN_INLIST_MAX_BYTES: usize = 512 * 1024;

/// Deepest expression-subquery nesting after expanding each `WITH` name to its body.
/// `DataFusion`'s invariant check validates each expression subquery once from every enclosing
/// level's walk, doubling work per level (`datafusion-expr` 56.0.0
/// `logical_plan/invariants.rs:120-165`, three times per statement in release).
pub(crate) const MAX_SUBQUERY_DEPTH: usize = 8;

/// Default catalog name registered by [`template`].
pub(crate) const DEFAULT_CATALOG: &str = tables::Catalog::Chain.name();
/// Default schema name registered by [`template`].
pub(crate) const DEFAULT_SCHEMA: &str = "public";

/// A declaration snapshot loaded once in the zygote or on demand in a worker.
pub(crate) struct Declared {
    pub key: (u64, [Option<u32>; 2]),
    pub catalogs: Arc<dyn CatalogProviderList>,
    pub functions: Arc<Functions>,
    pub source: Arc<tables::CatalogSource>,
}

impl Declared {
    pub(crate) fn load(client: &Client) -> Result<Self, DataFusionError> {
        let key = client.open().declaration_key;
        let (catalogs, functions, source) =
            tables::declare(DEFAULT_CATALOG, DEFAULT_SCHEMA, client)?;
        Ok(Self { key, catalogs: Arc::new(catalogs), functions: Arc::new(functions), source })
    }
}

/// One statement session inside a worker over one pinned boundary client.
pub(crate) struct Session {
    state: SessionState,
    control: Arc<StatementControl>,
    executor: Arc<parking_lot::Mutex<Worker>>,
    information_schema: bool,
    declared: Arc<Declared>,
    client: Arc<Client>,
}

impl core::fmt::Debug for Session {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Session")
            .field("head", &self.client.open().head.hash())
            .finish_non_exhaustive()
    }
}

/// The configuration, runtime services, and built-in + `ss58` functions every worker starts from.
pub(crate) fn template(
    ss58_format: Option<u16>,
) -> Result<(SessionStateBuilder, Arc<RuntimeEnv>), DataFusionError> {
    let mut config = SessionConfig::new()
        // reason: a statement reads its sources once, in order; a wider plan buys wall time
        // with the same or more CPU and holds a batch per partition.
        .with_target_partitions(1)
        .with_default_catalog_and_schema(DEFAULT_CATALOG, DEFAULT_SCHEMA)
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().optimizer.prefer_existing_sort = true;
    // reason: one pass suffices because materialize has already pushed filters into joins and
    // scans for every statement before the main pass runs.
    config.options_mut().optimizer.max_passes = 1;
    // reason: in-place sorting keeps the complete sort kernel within the statement's execution slot.
    config.options_mut().execution.sort_in_place_threshold_bytes = usize::MAX;
    // reason: a sort above a union sorts once after the gather, not once per input.
    config.options_mut().optimizer.repartition_sorts = false;
    config.options_mut().optimizer.hash_join_inlist_pushdown_max_distinct_values =
        JOIN_INLIST_MAX_VALUES;
    config.options_mut().optimizer.hash_join_inlist_pushdown_max_size = JOIN_INLIST_MAX_BYTES;
    config.options_mut().sql_parser.map_string_types_to_utf8view = false;
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config.options_mut().sql_parser.enable_ident_normalization = false;
    let mut aggregates = SessionStateDefaults::default_aggregate_functions();
    if let Some(sum) = aggregates.iter_mut().find(|function| function.name() == "sum") {
        *sum = Arc::new(AggregateUDF::new_from_impl(arithmetic::IntegerSum::new(Arc::clone(sum))));
    }
    let format = ss58_format.map(sp_core::crypto::Ss58AddressFormat::from);
    let mut scalars = SessionStateDefaults::default_scalar_functions();
    scalars.push(Arc::new(ss58::encode(format)));
    scalars.push(Arc::new(ss58::decode(format)));
    let comparisons = Arc::new(ss58::Comparisons);
    let first: Arc<dyn ExprPlanner> = Arc::<ss58::Comparisons>::clone(&comparisons);
    let mut existing_planners = SessionStateDefaults::default_expr_planners();
    let mut planners = Vec::with_capacity(existing_planners.len() + 2);
    planners.push(first);
    planners.push(Arc::new(arithmetic::Quotient));
    planners.append(&mut existing_planners);
    let state = SessionStateBuilder::new()
        .with_config(config)
        .with_file_formats(SessionStateDefaults::default_file_formats())
        .with_expr_planners(planners)
        .with_scalar_functions(scalars);
    let mut table_functions = SessionStateDefaults::default_table_functions();
    table_functions.extend(tables::FUNCTIONS.into_iter().map(|name| {
        Arc::new(datafusion::catalog::TableFunction::new(
            String::from(name),
            Arc::new(tables::TableFunction { name }),
        ))
    }));
    let mut state = state
        .with_aggregate_functions(aggregates)
        .with_window_functions(SessionStateDefaults::default_window_functions())
        .with_table_function_list(table_functions)
        .with_optimizer_rule(Arc::new(history::ValuePaths));
    install_physical_rules(&mut state);
    install_analyzer_rules(&mut state, comparisons);
    let runtime = RuntimeEnvBuilder::new()
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_metadata_cache_limit(0)
        .with_object_list_cache_limit(0)
        .with_file_statistics_cache_limit(0)
        .build_arc()?;
    Ok((state, runtime))
}

fn install_physical_rules(state: &mut SessionStateBuilder) {
    let physical = &mut state.physical_optimizers().get_or_insert_default().rules;
    for rule in physical.iter_mut() {
        if rule.name() == EnsureRequirements.name() {
            *rule = Arc::new(EnsureRequirements);
        }
    }
}

fn install_analyzer_rules(state: &mut SessionStateBuilder, comparisons: Arc<ss58::Comparisons>) {
    let analyzer = state.analyzer().get_or_insert_default();
    let mut rules: Vec<Arc<dyn datafusion::optimizer::analyzer::AnalyzerRule + Send + Sync>> =
        Vec::with_capacity(analyzer.rules.len() + 5);
    // Account IN operands must be comparable before native coercion. Checked operators use its
    // resulting types and must reach the optimizer before it simplifies their expressions.
    rules.push(Arc::new(planner::Rewrite::new(comparisons, ss58::Comparisons::needed)));
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(crate::block::time::Precision),
        crate::block::time::Precision::needed,
    )));
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(arithmetic::FloatCoercion),
        arithmetic::FloatCoercion::needed,
    )));
    rules.append(&mut analyzer.rules);
    rules.push(Arc::new(planner::Rewrite::new(
        Arc::new(arithmetic::Checked),
        arithmetic::Checked::needed,
    )));
    rules.push(Arc::new(planner::Offsets));
    analyzer.rules = rules;
}

enum Parameters<'fields> {
    Bound(Vec<ScalarAndMetadata>),
    Unbound(&'fields mut ParameterFields),
}

/// The relations a statement is prepared over.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Relations {
    /// The relations the statement names.
    Named,
    /// None: the statement is planned over the metadata's declarations alone.
    Declared,
}

impl Session {
    pub(crate) fn try_new_session(
        template: &SessionStateBuilder,
        runtime: &Arc<RuntimeEnv>,
        executor: Arc<parking_lot::Mutex<Worker>>,
        declared: Arc<Declared>,
        client: Arc<Client>,
    ) -> Result<Self, DataFusionError> {
        let versions = Arc::new(planner::VersionPlanner::default());
        let mut state = template
            .clone()
            .with_runtime_env(Arc::clone(runtime))
            .with_type_planner(Arc::<planner::VersionPlanner>::clone(&versions))
            .build();
        let control = Arc::new(StatementControl::default());
        state.config_mut().set_extension(Arc::clone(&control));
        state.config_mut().set_extension(Arc::clone(&versions));
        state.register_relation_planner(versions)?;
        state.register_catalog_list(Arc::clone(&declared.catalogs));
        Ok(Self { state, control, executor, information_schema: false, declared, client })
    }

    pub(crate) const fn control(&self) -> &Arc<StatementControl> {
        &self.control
    }

    pub(crate) fn task_context(&self) -> Arc<TaskContext> {
        if self.information_schema {
            return self.state.task_ctx();
        }
        // reason: planned expressions hold their UDFs. Only information_schema reads registry maps.
        Arc::new(TaskContext::new(
            None,
            String::from(self.state.session_id()),
            self.state.config().clone(),
            HashMap::default(),
            HashMap::default(),
            HashMap::default(),
            HashMap::default(),
            Arc::clone(self.state.runtime_env()),
        ))
    }

    pub(crate) async fn stream(
        self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        control::contained_future(self.stream_inner(sql, parameters)).await
    }

    pub(crate) fn schema(
        self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> impl Future<Output = Result<SchemaRef, DataFusionError>> {
        self.schemas(sql, Some(parameters))
            .map_ok(|result| result.expect("only an unbound statement can defer its schema").0)
    }

    pub(crate) async fn schemas(
        self,
        sql: &str,
        parameters: Option<Vec<ScalarAndMetadata>>,
    ) -> Result<Option<(SchemaRef, ParameterFields)>, DataFusionError> {
        control::contained_future(self.schema_inner(sql, parameters)).await
    }

    async fn stream_inner(
        mut self,
        sql: &str,
        parameters: Vec<ScalarAndMetadata>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let (plan, statement) = self
            .prepare_inner(sql, Parameters::Bound(parameters), Relations::Named)
            .await?
            .expect("only an unbound statement can defer planning");
        let inputs = status::read(&statement, &plan)?;
        // reason: providers hold what they read; status was the statement's last reader.
        drop(statement);
        let context = self.task_context();
        let physical = execution::physical_plan(&self.state, &plan).await?;
        let status = status::value(self.client.open(), &inputs);
        let schema = physical.schema();
        let schema = status::attach(&schema, &status);
        let (stream, analyze) = physical.stream(context);
        let fields = if analyze.is_some() { stream.schema() } else { Arc::clone(&schema) };
        let rows = stream.map(move |batch| attach(batch, &fields));
        let control = Arc::clone(self.control());
        let rows = match analyze {
            Some(report) => Either::Left(Box::pin(futures::stream::once(report.analyze(
                rows,
                Arc::clone(&schema),
                move || Cost::measured(&control),
            )))),
            None => Either::Right(rows),
        };
        let rows = table::holding(rows, (plan, self));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, control::contained_stream(rows))))
    }

    async fn schema_inner(
        mut self,
        sql: &str,
        parameters: Option<Vec<ScalarAndMetadata>>,
    ) -> Result<Option<(SchemaRef, ParameterFields)>, DataFusionError> {
        let mut fields = ParameterFields::default();
        let mode = match parameters {
            Some(values) => Parameters::Bound(values),
            None => Parameters::Unbound(&mut fields),
        };
        let Some((plan, _statement)) = self.prepare_inner(sql, mode, Relations::Declared).await?
        else {
            return Ok(None);
        };
        let schema = if fields.count == 0 {
            execution::physical_plan(&self.state, &plan).await?.schema()
        } else {
            exported::offsets(plan.schema().as_arrow())?
        };
        Ok(Some((schema, fields)))
    }

    fn bind_calls(
        &mut self,
        statement: &mut Statement,
        prepared: &tables::Statement,
    ) -> Result<Option<Arc<crate::call::Listing>>, DataFusionError> {
        let mut query = statement;
        // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
        while let Statement::Explain(explain) = query {
            query = &mut explain.statement;
        }
        let Statement::Statement(ast) = query else { return Ok(None) };
        let mut bindings = crate::call::Bindings::new(
            &self.declared.functions,
            &mut self.state,
            prepared,
            &self.control,
            &self.executor,
        );
        let listing = if self.information_schema
            && !prepared.declarations_only
            && matches!(
                ast.as_ref(),
                ast::Statement::Query(_) | ast::Statement::ShowFunctions { filter: _ }
            ) {
            Some(bindings.listing())
        } else {
            None
        };
        let missing = ss58::expressions(ast, &mut bindings)?;
        if let Some((owner, member)) = missing {
            return Err(missing_call(prepared, &owner, &member)?);
        }
        Ok(listing)
    }

    async fn prepare_inner(
        &mut self,
        sql: &str,
        input: Parameters<'_>,
        relations: Relations,
    ) -> Result<Option<(LogicalPlan, Arc<tables::Statement>)>, DataFusionError> {
        self.state.mark_start_execution();
        let mut statement = statement(&self.state, sql, self.client.open().head.number)?;
        let (values, fields) = match input {
            Parameters::Bound(values) => (values, None),
            Parameters::Unbound(fields) => (Vec::new(), Some(fields)),
        };
        let count = values.len();
        let parameters = ParamValues::List(values);
        let bindings = if fields.is_some() { None } else { Some(&parameters) };
        if !can_plan(&statement, bindings)? {
            return Ok(None);
        }
        let mode = if relations == Relations::Declared || describes(&statement) {
            Relations::Declared
        } else {
            Relations::Named
        };
        let references = self.state.resolve_table_references(&statement)?;
        let catalog = &self.state.config_options().catalog;
        self.information_schema = discovery::requested(&references, &catalog.default_catalog);
        let prepared = Arc::new(tables::Statement::new(Arc::clone(&self.client), parameters, mode));
        let listing = self.bind_calls(&mut statement, &prepared)?;
        let original_config = self.state.config().clone();
        let mut planning_config = original_config.clone().with_extension(Arc::clone(&prepared));
        if planning_config.information_schema() != self.information_schema {
            planning_config.options_mut().catalog.information_schema = self.information_schema;
        }
        *self.state.config_mut() = planning_config;
        let versions = self
            .state
            .config()
            .get_extension::<planner::VersionPlanner>()
            .expect("each session registers a version planner");
        let bound = versions.bind(Arc::clone(&prepared));
        let planned = planner::plan(&self.state, statement, count).await;
        drop(bound);
        *self.state.config_mut() = original_config;
        let discover =
            if self.information_schema { Some((&self.state, listing.as_ref())) } else { None };
        let (plan, read) = planned?;
        if let Some(fields) = fields {
            let _ = plan.visit(fields)?;
            if fields.count != 0 {
                return Ok(Some((read.bind(plan, None, discover)?, prepared)));
            }
        }
        let plan = read.bind(plan, Some(&prepared.parameters), discover)?;
        let plan = tables::materialize(&self.state, &prepared, plan)?;
        Ok(Some((plan, prepared)))
    }
}

fn missing_call(
    prepared: &tables::Statement,
    owner: &str,
    member: &str,
) -> Result<DataFusionError, DataFusionError> {
    let head = prepared.client.open().head.number;
    let mut charge = Charge::default();
    let name = TableReference::partial(owner, member);
    let mut spans = Vec::new();
    for kind in [Kind::Storage, Kind::Api, Kind::View] {
        let rows = crate::storage::Rows::declarations(
            &prepared.client,
            kind,
            owner,
            member,
            head,
            &mut charge,
        )?;
        if kind == Kind::Storage
            && matches!(rows.typed(&(head..=head)).next(), None | Some((_, _, Held::Untyped(None))))
        {
            return Ok(crate::storage::unknown(&name, head));
        }
        for (_, span, held) in rows.typed(&(0..=head)) {
            if matches!(held, Held::Typed { declared: Some(_), retained: _ }) {
                spans.push(span);
            }
        }
    }
    spans.sort_unstable_by_key(|span| *span.start());
    Ok(crate::error::declared::absent(&name, head, None, spans.into_iter()))
}

/// Whether `statement` is `DESCRIBE` or `DESC` of a table or of a statement.
fn describes(statement: &Statement) -> bool {
    matches!(
        statement,
        Statement::Statement(statement) if matches!(statement.as_ref(),
            ast::Statement::ExplainTable { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, hive_format: _, has_table_keyword: _, table_name: _ }
            | ast::Statement::Explain { describe_alias: DescribeAlias::Describe | DescribeAlias::Desc, analyze: _, verbose: _, query_plan: _, estimate: _, statement: _, format: _, options: _ }
        )
    )
}

/// `batch` with its result schema.
fn attach(
    batch: Result<RecordBatch, DataFusionError>,
    fields: &SchemaRef,
) -> Result<RecordBatch, DataFusionError> {
    batch?.with_schema(Arc::clone(fields)).map_err(DataFusionError::from)
}

/// Parses `sql` in the node's dialect, [`SqlDialect`].
pub(crate) fn statement(
    state: &SessionState,
    sql: &str,
    head: u32,
) -> Result<Statement, DataFusionError> {
    let dialect = &SqlDialect;
    let mut tokens =
        Tokenizer::new(dialect, sql).tokenize_with_location().map_err(ParserError::from)?;
    for token in &mut tokens {
        if let Token::Number(text, _) = &mut token.token {
            positional(text)?;
        }
    }
    let mut parser = DFParserBuilder::new(tokens)
        .with_dialect(dialect)
        .with_recursion_limit(usize::MAX)
        .build()?;
    let mut statements = match parser.parse_statements() {
        Ok(statements) => statements,
        Err(error) => {
            let index = parser.parser.index();
            let parsed_tokens = parser.parser.into_tokens();
            if let Some(malformed) = malformed_version(&parsed_tokens, index, head) {
                return Err(DataFusionError::External(Box::new(malformed)));
            }
            return Err(error);
        }
    };
    if statements.len() > 1 {
        return Err(DataFusionError::NotImplemented(String::from(
            "The context currently only supports a single SQL statement",
        )));
    }
    let Some(statement) = statements.pop_front() else {
        return Err(DataFusionError::Plan(String::from(
            "No SQL statements were provided in the query string",
        )));
    };
    check_statement_bounds(state, &statement)?;
    Ok(statement)
}

/// Recognizes a parse error immediately after `VERSION AS OF`, using the same parse's tokens.
fn malformed_version(tokens: &[TokenWithSpan], index: usize, head: u32) -> Option<SqlError> {
    let significant: Vec<&Token> = tokens
        .iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .map(|token| &token.token)
        .collect();
    let position = tokens
        .iter()
        .take(index)
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .count();
    let start = if is_version_as_of(significant.get(..position)?) {
        position
    } else if let Some(previous) = position.checked_sub(1)
        && is_version_as_of(significant.get(..previous)?)
        && !matches!(significant.get(previous), Some(Token::Number(_, _) | Token::Placeholder(_)))
    {
        previous
    } else {
        return None;
    };
    let first = significant.get(start)?;
    let written = if matches!(first, Token::Minus | Token::Plus)
        && let Some(Token::Number(digits, _)) = significant.get(start + 1)
    {
        format!("{first}{digits}")
    } else {
        format!("{first}")
    };
    Some(SqlError::MalformedVersion { written, head })
}

fn is_version_as_of(tokens: &[&Token]) -> bool {
    matches!(
        tokens,
        [.., Token::Word(version), Token::Word(as_kw), Token::Word(of_kw)]
            if version.keyword == Keyword::VERSION
                && as_kw.keyword == Keyword::AS
                && of_kw.keyword == Keyword::OF
    )
}

/// A source that needs a parameter's value can only be planned after binding.
fn can_plan(
    statement: &Statement,
    parameters: Option<&ParamValues>,
) -> Result<bool, DataFusionError> {
    let mut current = statement;
    // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
    while let Statement::Explain(explain) = current {
        current = &explain.statement;
    }
    if let Statement::Statement(ast) = current
        && let ControlFlow::Break(result) =
            ast.visit(&mut FunctionPlaceholders { parameters, inside: 0 })
    {
        return result;
    }
    Ok(true)
}

struct FunctionPlaceholders<'params> {
    parameters: Option<&'params ParamValues>,
    inside: usize,
}

impl FunctionPlaceholders<'_> {
    fn needs_value(&self, table: &ast::TableFactor) -> bool {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only table arguments and versions need bound values"
        )]
        match table {
            ast::TableFactor::Table {
                name: _,
                alias: _,
                args,
                with_hints: _,
                version,
                with_ordinality: _,
                partitions: _,
                json_path: _,
                sample: _,
                index_hints: _,
            } => args.is_some() || (self.parameters.is_none() && version.is_some()),
            ast::TableFactor::Function {
                lateral: _,
                name: _,
                args: _,
                with_ordinality: _,
                alias: _,
            } => true,
            _ => false,
        }
    }
}

impl Visitor for FunctionPlaceholders<'_> {
    type Break = Result<bool, DataFusionError>;

    fn pre_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if self.needs_value(table) {
            self.inside += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if self.needs_value(table) {
            self.inside = self.inside.saturating_sub(1);
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_value(&mut self, value: &ast::ValueWithSpan) -> ControlFlow<Self::Break> {
        if self.inside > 0
            && let ast::Value::Placeholder(id) = &value.value
        {
            let Some(parameters) = self.parameters else { return ControlFlow::Break(Ok(false)) };
            if let Err(error) = parameters.get_placeholders_with_values(id) {
                return ControlFlow::Break(Err(error));
            }
        }
        ControlFlow::Continue(())
    }
}

fn check_statement_bounds(
    state: &SessionState,
    statement: &Statement,
) -> Result<(), DataFusionError> {
    let mut bounds = StatementBounds {
        normalize: state.config_options().sql_parser.enable_ident_normalization,
        subquery_depth: 0,
        ctes: Vec::new(),
        bodies: vec![BodyBounds { max_depth: 0, base_depth: 0 }],
        scopes: Vec::new(),
    };
    let mut current = statement;
    // Bound: unwraps one Explain wrapper per pass until reaching the inner statement.
    let flow = loop {
        match current {
            Statement::Explain(explain) => current = &explain.statement,
            Statement::Statement(ast) => break ast.visit(&mut bounds),
            Statement::CopyTo(copy) => match &copy.source {
                CopyToSource::Query(query) => break query.visit(&mut bounds),
                CopyToSource::Relation(_) => break ControlFlow::Continue(()),
            },
            Statement::CreateExternalTable(create) => {
                break visit_external_table(create, &mut bounds);
            }
            Statement::CreateExternalCatalog(_) | Statement::Reset(_) => {
                break ControlFlow::Continue(());
            }
        }
    };
    if let ControlFlow::Break(error) = flow {
        return Err(error);
    }
    Ok(())
}

fn visit_external_table(
    create: &CreateExternalTable,
    bounds: &mut StatementBounds,
) -> ControlFlow<DataFusionError> {
    for column in &create.columns {
        column.visit(bounds)?;
    }
    for ordering in &create.order_exprs {
        for item in ordering {
            item.expr.visit(bounds)?;
        }
    }
    ControlFlow::Continue(())
}

struct BodyBounds {
    max_depth: usize,
    base_depth: usize,
}

struct QueryScope {
    saved_ctes: usize,
    pending_ctes: Vec<String>,
    cte_name: Option<String>,
}
const _: () = assert!(size_of::<BodyBounds>() <= 32, "a body bound stays compact on the stack");
const _: () = assert!(size_of::<QueryScope>() <= 64, "a query scope stays compact on the stack");

struct StatementBounds {
    normalize: bool,
    subquery_depth: usize,
    ctes: Vec<(String, usize)>,
    bodies: Vec<BodyBounds>,
    scopes: Vec<QueryScope>,
}

impl StatementBounds {
    fn record_depth(&mut self, extra: usize) -> ControlFlow<DataFusionError> {
        let total = self.subquery_depth.saturating_add(extra);
        if total > MAX_SUBQUERY_DEPTH {
            return ControlFlow::Break(DataFusionError::External(Box::new(
                SqlError::SubqueriesTooDeep,
            )));
        }
        let body = self.bodies.last_mut().expect("root body stays on stack");
        body.max_depth = body.max_depth.max(total - body.base_depth);
        ControlFlow::Continue(())
    }
}

impl Visitor for StatementBounds {
    type Break = DataFusionError;

    fn pre_visit_query(&mut self, query: &ast::Query) -> ControlFlow<Self::Break> {
        let cte_name = self.scopes.last_mut().and_then(|scope| scope.pending_ctes.pop());
        if cte_name.is_some() {
            self.bodies.push(BodyBounds { max_depth: 0, base_depth: self.subquery_depth });
        }
        let normalizer = IdentNormalizer::new(self.normalize);
        let pending_ctes = match &query.with {
            Some(with) => with
                .cte_tables
                .iter()
                .rev()
                .map(|cte| normalizer.normalize(cte.alias.name.clone()))
                .collect(),
            None => Vec::new(),
        };
        self.scopes.push(QueryScope { saved_ctes: self.ctes.len(), pending_ctes, cte_name });
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _: &ast::Query) -> ControlFlow<Self::Break> {
        let scope = self.scopes.pop().expect("every query scope closes once");
        self.ctes.truncate(scope.saved_ctes);
        if let Some(name) = scope.cte_name {
            let body = self.bodies.pop().expect("every CTE body matches its scope");
            self.ctes.push((name, body.max_depth));
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, table: &ast::TableFactor) -> ControlFlow<Self::Break> {
        if let ast::TableFactor::Table {
            name,
            alias: _,
            args: None,
            with_hints: _,
            version: _,
            with_ordinality: _,
            partitions: _,
            json_path: _,
            sample: _,
            index_hints: _,
        } = table
            && let Ok(reference) = datafusion::sql::planner::object_name_to_table_reference(
                name.clone(),
                self.normalize,
            )
        {
            let target = format!("{reference}");
            if let Some(&(_, depth)) = self.ctes.iter().rev().find(|(cte, _)| *cte == target) {
                return self.record_depth(depth);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<Self::Break> {
        if is_expression_subquery(expression) {
            self.subquery_depth += 1;
            self.record_depth(0)?;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expression: &ast::Expr) -> ControlFlow<Self::Break> {
        if is_expression_subquery(expression) {
            self.subquery_depth -= 1;
        }
        ControlFlow::Continue(())
    }
}

const fn is_expression_subquery(expression: &ast::Expr) -> bool {
    matches!(
        expression,
        ast::Expr::Subquery(_)
            | ast::Expr::InSubquery { expr: _, subquery: _, negated: _ }
            | ast::Expr::Exists { subquery: _, negated: _ }
    )
}

/// Writes a number literal whose exponent exceeds its fraction digits as the digits it denotes:
/// `1e9` as `1000000000.`, which reads as `Decimal128(10, 0)`. `DataFusion` 56 still parses
/// `1e9` as `Decimal128(1, -9)`, which would give `block / 1e9` a narrower decimal type than
/// `block / 1000000000.` or a bound `Decimal128(10, 0)` parameter.
fn positional(text: &mut String) -> Result<(), DataFusionError> {
    let Some((mantissa, exponent)) = text.split_once(['e', 'E']) else { return Ok(()) };
    if exponent.starts_with('-') {
        return Ok(());
    }
    // The tokenizer leaves only digits after the sign, so an exponent that does not parse is past
    // every precision, as `usize::MAX` is.
    let exponent = exponent.parse::<usize>().unwrap_or(usize::MAX);
    let fraction = mantissa
        .split_once('.')
        .map(|(_, fraction)| fraction.chars().filter(char::is_ascii_digit).count())
        .unwrap_or(0);
    let Some(shift) = exponent.checked_sub(fraction).filter(|shift| *shift > 0) else {
        return Ok(());
    };
    let digits: String =
        mantissa.trim_start_matches(['0', '.', '_']).chars().filter(char::is_ascii_digit).collect();
    let widest = usize::from(arrow::datatypes::DECIMAL256_MAX_PRECISION);
    *text = if digits.is_empty() {
        String::from("0.")
    } else if digits.len().checked_add(shift).is_some_and(|precision| precision <= widest) {
        format!("{digits}{:0<shift$}.", "")
    } else {
        return Err(DataFusionError::NotImplemented(format!(
            "Decimal precision of {text} exceeds the maximum supported precision: {widest}"
        )));
    };
    Ok(())
}
