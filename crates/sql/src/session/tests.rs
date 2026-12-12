use crate::session::control::{PLANNING_STACK_BYTES, PlanningWorker};
use crate::session::planning::{self, Planning, Shape};
use crate::session::pool::Pool;
use crate::session::{Head, Relations, Session};
use crate::tables;
use core::cmp::Ordering;
use core::hash::{Hash, Hasher};
use core::sync::atomic::{self, AtomicUsize};
use datafusion::common::tree_node::{Transformed, TreeNodeRecursion};
use datafusion::common::{DFSchemaRef, DataFusionError, ParamValues, Result, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::logical_plan::{Extension, InvariantLevel};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::optimizer::analyzer::Analyzer;
use datafusion::optimizer::optimizer::Optimizer;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use futures::TryStreamExt as _;
use std::fmt;
use std::sync::Arc;
use tokio::sync::Semaphore;

pub(crate) const SCALARS: [&str; 160] = [
    "abs",
    "acos",
    "acosh",
    "arrow_field",
    "arrow_metadata",
    "arrow_typeof",
    "ascii",
    "asin",
    "asinh",
    "atan",
    "atan2",
    "atanh",
    "bit_length",
    "btrim",
    "cast_to_type",
    "cbrt",
    "ceil",
    "character_length",
    "chr",
    "coalesce",
    "concat",
    "contains",
    "cos",
    "cosh",
    "cot",
    "current_date",
    "current_time",
    "date_bin",
    "date_part",
    "date_trunc",
    "decode",
    "degrees",
    "encode",
    "ends_with",
    "exp",
    "factorial",
    "file_row_index",
    "find_in_set",
    "floor",
    "from_unixtime",
    "gcd",
    "get_field",
    "greatest",
    "initcap",
    "input_file_name",
    "isnan",
    "iszero",
    "lcm",
    "least",
    "left",
    "levenshtein",
    "ln",
    "log",
    "log10",
    "log2",
    "lower",
    "ltrim",
    "make_date",
    "make_time",
    "named_struct",
    "nanvl",
    "now",
    "nullif",
    "nvl",
    "nvl2",
    "octet_length",
    "overlay",
    "pi",
    "power",
    "radians",
    "random",
    "regexp_count",
    "regexp_instr",
    "regexp_like",
    "regexp_match",
    "reverse",
    "right",
    "round",
    "rtrim",
    "signum",
    "sin",
    "sinh",
    "split_part",
    "sqrt",
    "starts_with",
    "strpos",
    "struct",
    "substr",
    "substr_index",
    "tan",
    "tanh",
    "to_char",
    "to_date",
    "to_hex",
    "to_local_time",
    "to_time",
    "to_timestamp",
    "to_timestamp_micros",
    "to_timestamp_millis",
    "to_timestamp_nanos",
    "to_timestamp_seconds",
    "to_unixtime",
    "translate",
    "trunc",
    "try_cast_to_type",
    "union_extract",
    "union_tag",
    "upper",
    "uuid",
    "version",
    "with_metadata",
    "array_add",
    "array_any_value",
    "array_append",
    "array_avg",
    "array_compact",
    "array_concat",
    "array_dims",
    "array_distance",
    "array_distinct",
    "array_element",
    "array_except",
    "array_has",
    "array_has_all",
    "array_has_any",
    "array_intersect",
    "array_length",
    "array_max",
    "array_min",
    "array_ndims",
    "array_normalize",
    "array_pop_back",
    "array_pop_front",
    "array_position",
    "array_positions",
    "array_prepend",
    "array_product",
    "array_remove",
    "array_remove_all",
    "array_remove_n",
    "array_reverse",
    "array_scale",
    "array_slice",
    "array_sort",
    "array_subtract",
    "array_sum",
    "array_union",
    "arrays_zip",
    "cardinality",
    "cosine_distance",
    "empty",
    "flatten",
    "inner_product",
    "make_array",
    "map",
    "map_entries",
    "map_extract",
    "map_keys",
    "map_values",
    "string_to_array",
];

pub(crate) fn planning_worker() -> PlanningWorker {
    let pool = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .stack_size(PLANNING_STACK_BYTES)
            .build()
            .unwrap(),
    );
    PlanningWorker::new(move |job| pool.spawn(job))
}

pub(crate) fn lock_declarations(head: &Head) -> impl Drop + '_ {
    head.runtimes.lock()
}

impl Head {
    pub(crate) const fn template(&self) -> &SessionStateBuilder {
        &self.template
    }

    pub(crate) fn template_mut(&mut self) -> &mut SessionStateBuilder {
        self.idle_state = Arc::default();
        &mut self.template
    }
}

impl Session {
    pub(crate) fn tables(&self) -> &Arc<tables::Tables> {
        &self.tables
    }

    pub(crate) const fn state(&self) -> &SessionState {
        &self.state
    }

    pub(crate) fn native_reads(&self) -> Arc<Semaphore> {
        self.state.config().get_extension::<Semaphore>().unwrap()
    }

    pub(crate) fn state_mut(&mut self) -> &mut SessionState {
        self.reuse = None;
        &mut self.state
    }

    fn clone_for_planning(&self) -> Self {
        Self {
            state: self.state.clone(),
            information_schema: false,
            tables: Arc::clone(&self.tables),
            executor: self.executor.clone(),
            work: self.work.clone(),
            reuse: None,
            follow_head: false,
            runtimes: Arc::clone(&self.runtimes),
            revision: self.revision,
        }
    }

    #[expect(
        closure_returning_async_block,
        reason = "planning runs the future on a worker and needs it Send"
    )]
    pub(crate) async fn prepare(
        &self,
        sql: &str,
        parameters: ParamValues,
        declarations: bool,
    ) -> Result<(LogicalPlan, Arc<tables::Statement>), DataFusionError> {
        self.clone_for_planning()
            .planning(sql, parameters, move |mut session, sql, parameters| async move {
                let relations = if declarations { Relations::Declared } else { Relations::Named };
                session.prepare_inner(&sql, parameters, relations).await
            })
            .await
    }

    #[expect(
        closure_returning_async_block,
        reason = "planning runs the future on a worker and needs it Send"
    )]
    async fn plan_bounds(&self, sql: &str) -> Result<(usize, usize, bool), DataFusionError> {
        self.clone_for_planning()
            .planning(
                sql,
                ParamValues::List(Vec::new()),
                move |mut session, sql, parameters| async move {
                    let (plan, statement) =
                        session.prepare_inner(&sql, parameters, Relations::Named).await?;
                    let work = statement.control.work();
                    let callbacks = validation_callbacks(&plan);
                    let physical =
                        super::physical_plan(&mut session.state, &plan, &statement.control).await?;
                    Ok((work, callbacks, !physical.schema().fields().is_empty()))
                },
            )
            .await
    }
}

#[derive(Debug)]
struct InvariantVisits {
    input: LogicalPlan,
    visits: Arc<AtomicUsize>,
}

impl PartialEq for InvariantVisits {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
    }
}

impl Eq for InvariantVisits {}

impl PartialOrd for InvariantVisits {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl Hash for InvariantVisits {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
    }
}

impl UserDefinedLogicalNodeCore for InvariantVisits {
    fn name(&self) -> &str {
        "InvariantVisits"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn check_invariants(&self, _check: InvariantLevel) -> Result<()> {
        let _ = self.visits.fetch_add(1, atomic::Ordering::Relaxed);
        Ok(())
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }

    fn with_exprs_and_inputs(&self, exprs: Vec<Expr>, inputs: Vec<LogicalPlan>) -> Result<Self> {
        assert_eq!(exprs, []);
        assert_eq!(inputs.len(), 1);
        Ok(Self { input: inputs.into_iter().next().unwrap(), visits: Arc::clone(&self.visits) })
    }
}

#[tokio::test]
async fn native_scalar_subquery_invariants_repeat_descendants() {
    let state = SessionStateBuilder::new().build();
    for depth in [4, 8, 12, 16] {
        let sql = format!("{}SELECT 0{}", "SELECT (".repeat(depth), ")".repeat(depth));
        let tokens = Tokenizer::new(&GenericDialect {}, &sql)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count();
        assert_eq!(tokens, 3 * depth + 2);
        let visits = Arc::new(AtomicUsize::new(0));
        let mut inserted = 0;
        let plan = state
            .create_logical_plan(&sql)
            .await
            .unwrap()
            .transform_up_with_subqueries(|plan| {
                if matches!(&plan, LogicalPlan::Projection(projection)
                    if matches!(projection.expr.as_slice(), [Expr::Literal(..)]))
                {
                    inserted += 1;
                    Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                        node: Arc::new(InvariantVisits {
                            input: plan,
                            visits: Arc::clone(&visits),
                        }),
                    })))
                } else {
                    Ok(Transformed::no(plan))
                }
            })
            .unwrap()
            .data;
        assert_eq!(inserted, 1);
        let mut nodes = 0;
        let _ = plan
            .apply_with_subqueries(|_| {
                nodes += 1;
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(nodes, 3 * depth + 3);
        let expected = 2_usize << depth;
        plan.check_invariants(InvariantLevel::Executable).unwrap();
        assert_eq!(visits.swap(0, atomic::Ordering::Relaxed), expected);
        let mut rules = 0;
        let analyzed = Analyzer::new()
            .execute_and_check(plan, state.config_options(), |_, _| {
                rules += 1;
                assert_eq!(visits.load(atomic::Ordering::Relaxed), 0);
            })
            .unwrap();
        assert_eq!(rules, 2);
        assert_eq!(visits.swap(0, atomic::Ordering::Relaxed), expected);
        let optimized = Optimizer::with_rules(Vec::new())
            .optimize(analyzed, &state, |_, _| panic!("no optimizer rule installed"))
            .unwrap();
        assert_eq!(
            visits.load(atomic::Ordering::Relaxed),
            2 * expected,
            "optimizer input and output validation at depth {depth}"
        );
        assert_eq!(optimized.schema().fields().len(), 1);
    }
}

fn validation_callbacks(plan: &LogicalPlan) -> usize {
    let visits = Arc::new(AtomicUsize::new(0));
    let counted = plan
        .clone()
        .transform_up_with_subqueries(|plan| {
            if plan.inputs().is_empty() {
                Ok(Transformed::yes(LogicalPlan::Extension(Extension {
                    node: Arc::new(InvariantVisits { input: plan, visits: Arc::clone(&visits) }),
                })))
            } else {
                Ok(Transformed::no(plan))
            }
        })
        .unwrap()
        .data;
    counted.check_invariants(InvariantLevel::Executable).unwrap();
    visits.load(atomic::Ordering::Relaxed)
}

#[tokio::test]
async fn public_reader_statements_keep_small_shapes() {
    let context = datafusion::prelude::SessionContext::new();
    let numbers: arrow::array::ArrayRef = Arc::new(arrow::array::UInt32Array::from(vec![0]));
    let _ = context
        .register_batch(
            "blocks",
            arrow::record_batch::RecordBatch::try_from_iter([("number", numbers)]).unwrap(),
        )
        .unwrap();
    let state = context.state();
    for sql in [
        "SELECT max(number) FROM blocks",
        "SELECT 1 AS value",
        "SELECT $1 AS amount",
        "SELECT CAST(7000000000 AS BIGINT UNSIGNED) / 1000000000 AS value",
        "SELECT CAST(7500000000 AS BIGINT UNSIGNED) / 1e9 AS value",
        "SELECT CAST(5 AS BIGINT) / 1e9 AS value",
        "SELECT number FROM blocks",
        "SELECT number FROM blocks UNION ALL SELECT number FROM blocks",
        "SELECT value FROM range(0, 4000000) UNION ALL SELECT value FROM range(0, 4000000)",
    ] {
        let parameters =
            if sql.contains("$1") { vec![ScalarValue::UInt64(Some(1)).into()] } else { Vec::new() };
        let plan = state
            .create_logical_plan(sql)
            .await
            .unwrap()
            .replace_params_with_values(&ParamValues::List(parameters))
            .unwrap();
        assert!(Shape::plan(&plan).unwrap().work() <= planning::MAX_WORK);
        assert!(validation_callbacks(&plan) <= 2 * planning::MAX_WORK);
        let optimized = state.optimize(&plan).unwrap();
        assert!(Shape::plan(&optimized).unwrap().work() <= planning::MAX_WORK);
        assert!(validation_callbacks(&optimized) <= 2 * planning::MAX_WORK);
    }
}

#[tokio::test]
async fn excessive_subquery_work_is_refused_before_provider_preparation() {
    let (_directory, store, _, _) = crate::history::tests::store(1, None);
    let head = store.authority_set().head().unwrap().clone();
    let session = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).await.unwrap();
    let zeros = core::iter::repeat_n("0", 476).collect::<Vec<_>>().join("+");
    let mut scalar = format!("SELECT +{zeros} FROM missing_relation");
    for _ in 0..23 {
        scalar = format!("SELECT ({scalar})");
    }
    assert_eq!(
        Tokenizer::new(&GenericDialect {}, &scalar)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count(),
        1024
    );
    let mut cases = vec![scalar];
    for form in ["EXISTS", "0 IN", "0 = ANY", "0 = ALL"] {
        let mut sql = "SELECT 0 FROM missing_relation".to_owned();
        for _ in 0..8 {
            sql = format!("SELECT {form} ({sql})");
        }
        cases.push(sql);
    }
    let mut ctes = vec!["c0 AS (SELECT 0 AS v FROM missing_relation)".to_owned()];
    for index in 1..=23 {
        ctes.push(format!("c{index} AS (SELECT (SELECT v FROM c{}) AS v)", index - 1));
    }
    cases.push(format!("WITH {} SELECT v FROM c23", ctes.join(",")));
    let mut ctes = vec!["c0 AS (SELECT 0 AS v FROM missing_relation)".to_owned()];
    for index in 1..=16 {
        let previous = index - 1;
        ctes.push(format!(
            "c{index} AS (SELECT v FROM c{previous} UNION ALL SELECT v FROM c{previous})"
        ));
    }
    cases.push(format!("WITH {} SELECT v FROM c16", ctes.join(",")));
    let explained: Vec<_> = cases.iter().skip(1).map(|sql| format!("EXPLAIN {sql}")).collect();
    cases.extend(explained);
    for sql in cases {
        let _ = crate::session::statement(&session.state, &sql).unwrap();
        for declarations in [false, true] {
            let result = session
                .prepare(&sql, ParamValues::List(Vec::new()), declarations)
                .await
                .map(|(plan, _)| plan);
            assert!(
                matches!(result, Err(DataFusionError::ResourcesExhausted(_))),
                "excessive work reached provider preparation: {result:?}"
            );
        }
    }
}

#[tokio::test]
async fn the_last_admitted_shape_bounds_native_validation() {
    let state = SessionStateBuilder::new().build();
    let mut sql = "SELECT 0".to_owned();
    for _ in 0..4 {
        sql = format!("SELECT ({sql})");
    }
    let columns = planning::MAX_WORK / 16 - 25;
    for value in 1..=columns {
        sql.push_str(&format!(", {value}"));
    }
    let statement =
        state.sql_to_statement(&sql, &state.config_options().sql_parser.dialect).unwrap();
    let control = Planning::statement(&statement).unwrap();
    assert_eq!(control.work(), planning::MAX_WORK);
    assert!(
        Tokenizer::new(&GenericDialect {}, &sql)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count()
            <= crate::session::MAX_STATEMENT_TOKENS
    );
    let plan = state.create_logical_plan(&sql).await.unwrap();
    assert!(Shape::plan(&plan).unwrap().work() <= planning::MAX_WORK);
    let optimized = state.optimize(&plan).unwrap();
    assert!(Shape::plan(&optimized).unwrap().work() <= planning::MAX_WORK);
    assert!(validation_callbacks(&optimized) <= 2 * planning::MAX_WORK);
    assert_eq!(validation_callbacks(&plan), 62);
    assert!(validation_callbacks(&plan) <= 2 * planning::MAX_WORK);
    sql.push_str(&format!(", {}", columns + 1));
    let statement =
        state.sql_to_statement(&sql, &state.config_options().sql_parser.dialect).unwrap();
    assert!(matches!(Planning::statement(&statement), Err(DataFusionError::ResourcesExhausted(_))));
}

#[tokio::test]
async fn token_bound_statements_fit_the_work_budget() {
    fn tokens(sql: &str) -> usize {
        Tokenizer::new(&GenericDialect {}, sql)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count()
    }

    let bound = crate::session::MAX_STATEMENT_TOKENS;
    let at_bound = |head: &str, step: &str, tail: &str, filler: &str| {
        let steps = (bound - tokens(&format!("{head}{tail}"))) / tokens(step);
        let mut sql = format!("{head}{}{tail}", step.repeat(steps));
        if tokens(&sql) + 1 == bound {
            sql.push_str(filler);
        }
        assert_eq!(tokens(&sql), bound);
        sql
    };
    let (_directory, store) = crate::history::tests::genesis_store(4);
    let head = store.authority_set().head().unwrap().clone();
    let session = Session::new(
        &Head::new(Arc::clone(&store)).with_planning_worker(planning_worker()),
        head,
        64 << 20,
    )
    .await
    .unwrap();
    let mut statements = vec![
        at_bound("SELECT 0", "+0", "", " v"),
        at_bound("SELECT number FROM blocks WHERE number=1", " OR number=0", "", ""),
        at_bound("SELECT number FROM blocks ORDER BY number", "+number", "", " DESC"),
        at_bound(
            "SELECT number FROM blocks WHERE number IN (SELECT number FROM blocks ORDER BY number",
            "+number",
            ")",
            "",
        ),
        at_bound("SELECT key FROM storage_diff(1", "+0", ",2) d", ""),
    ];
    for (opening, closing) in [("- ", ""), ("(", ")")] {
        let nested = |depth: usize| {
            at_bound(
                &format!("SELECT {}0", opening.repeat(depth)),
                "+0",
                &closing.repeat(depth),
                " v",
            )
        };
        let depth = (0..)
            .find(|depth| {
                let Err(error) = crate::session::statement(&session.state, &nested(depth + 1))
                else {
                    return false;
                };
                assert!(matches!(error.find_root(), DataFusionError::SQL(source, _)
                    if matches!(source.as_ref(), datafusion::sql::sqlparser::parser::ParserError::RecursionLimitExceeded)),
                    "{error}");
                true
            })
            .unwrap();
        statements.push(nested(depth));
    }
    statements.push(format!("{}\n-- {}", statements[0], "0+".repeat(bound)));
    for sql in statements {
        let (work, callbacks, has_fields) = session.plan_bounds(&sql).await.unwrap();
        assert!(work <= planning::MAX_WORK);
        assert!(callbacks <= 2 * planning::MAX_WORK);
        assert!(has_fields);
    }
}

#[derive(Debug)]
struct PlanningThreads {
    caller: std::thread::ThreadId,
    calls: Arc<AtomicUsize>,
    inline: Arc<AtomicUsize>,
}

impl datafusion::optimizer::analyzer::AnalyzerRule for PlanningThreads {
    fn name(&self) -> &str {
        "planning_threads"
    }

    fn analyze(
        &self,
        plan: LogicalPlan,
        _config: &datafusion::common::config::ConfigOptions,
    ) -> Result<LogicalPlan> {
        let _ = self.calls.fetch_add(1, atomic::Ordering::Relaxed);
        if std::thread::current().id() == self.caller {
            let _ = self.inline.fetch_add(1, atomic::Ordering::Relaxed);
        }
        Ok(plan)
    }
}

#[tokio::test]
async fn planning_phases_leave_the_async_caller() {
    let (_directory, store) = crate::history::tests::genesis_store(0);
    let calls = Arc::new(AtomicUsize::new(0));
    let inline = Arc::new(AtomicUsize::new(0));
    let mut head = Head::new(store);
    head.template.analyzer().get_or_insert_with(Analyzer::new).rules.push(Arc::new(
        PlanningThreads {
            caller: std::thread::current().id(),
            calls: Arc::clone(&calls),
            inline: Arc::clone(&inline),
        },
    ));
    for schema in [false, true] {
        for sql in ["SELECT number FROM blocks", "EXPLAIN SELECT number FROM blocks"] {
            let session = head.session(None, 64 << 20).await.unwrap().unwrap();
            let before = calls.load(atomic::Ordering::Relaxed);
            let parameters = ParamValues::List(Vec::new());
            if schema {
                let _ = session.schema(sql, parameters).await.unwrap();
            } else {
                drop(session.stream(sql, parameters).await.unwrap());
            }
            assert!(calls.load(atomic::Ordering::Relaxed) > before, "{sql}");
            assert_eq!(
                inline.load(atomic::Ordering::Relaxed),
                0,
                "planning ran on the async caller: schema={schema}, {sql}"
            );
        }
    }
}

#[tokio::test]
async fn admitted_subqueries_answer_like_copied_rows() {
    let (_directory, store) = crate::history::tests::genesis_store(16);
    let head = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let session = Session::new(&owner, head.clone(), 64 << 20).await.unwrap();
    let stream =
        session.stream("SELECT number FROM blocks", ParamValues::List(Vec::new())).await.unwrap();
    let schema = stream.schema();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let table = datafusion::catalog::MemTable::try_new(schema, vec![batches]).unwrap();
    let reference = datafusion::prelude::SessionContext::new();
    let _ = reference.register_table("blocks", Arc::new(table)).unwrap();
    let expression = core::iter::repeat_n("number", 256).collect::<Vec<_>>().join("+");
    let analytic =
        format!("SELECT (SELECT (SELECT (SELECT max({expression}) FROM blocks))) AS total");
    for sql in [
        "SELECT number, (SELECT max(number) FROM blocks) AS latest FROM blocks ORDER BY number",
        "SELECT number FROM blocks b WHERE EXISTS (SELECT 1 FROM blocks c WHERE c.number=b.number) ORDER BY number",
        "SELECT number FROM blocks WHERE number IN (SELECT number FROM blocks) ORDER BY number",
        "SELECT number FROM blocks WHERE number = ANY (SELECT number FROM blocks) ORDER BY number",
        "SELECT number FROM blocks WHERE number >= ALL (SELECT number FROM blocks) ORDER BY number",
        "WITH a AS (SELECT number FROM blocks), b AS (SELECT (SELECT max(number) FROM a) AS number) SELECT number FROM b",
        "WITH a AS (SELECT number FROM blocks), b AS (SELECT number FROM a UNION ALL SELECT number FROM a) SELECT number FROM b ORDER BY number",
        "WITH \"KeepCase\" AS (SELECT number FROM blocks) SELECT number FROM \"KeepCase\" ORDER BY number",
        "SELECT (SELECT NULLIF(number, number) FROM blocks WHERE false) AS absent",
    ]
    .into_iter()
    .chain(core::iter::once(analytic.as_str()))
    {
        let stream = Session::new(&owner, head.clone(), 64 << 20)
            .await
            .unwrap()
            .stream(sql, ParamValues::List(Vec::new()))
            .await
            .unwrap();
        let schema = stream.schema();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        let actual = arrow::compute::concat_batches(&schema, &batches).unwrap();
        let frame = reference.sql(sql).await.unwrap();
        let expected_schema = Arc::new(frame.schema().as_arrow().clone());
        let expected_batches = frame.collect().await.unwrap();
        let expected = arrow::compute::concat_batches(&expected_schema, &expected_batches).unwrap();
        assert_eq!(
            actual.schema().fields(),
            expected.schema().fields(),
            "{sql}"
        );
        assert_eq!(actual.num_rows(), expected.num_rows(), "{sql}");
        assert_eq!(actual.columns(), expected.columns(), "{sql}");
    }
    let sql = "SELECT (SELECT number FROM blocks WHERE false) AS absent";
    let expected = reference.sql(sql).await.unwrap().collect().await.unwrap_err();
    let actual = Session::new(&owner, head, 64 << 20)
        .await
        .unwrap()
        .stream(sql, ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert_eq!(actual.find_root().to_string(), expected.find_root().to_string());
    assert!(expected.to_string().contains("declared as non-nullable"));
}

#[tokio::test]
async fn temporal_unpinned_execution_starts_at_the_current_head() {
    use crate::history::tests::runtimes::{append, setup};
    use sp_storage::well_known_keys::CODE;
    use std::collections::BTreeMap;

    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let state = BTreeMap::from([(Vec::from(CODE), code)]);
    let (_directory, store, headers, mut authority, _) =
        setup(&[state.clone(), state.clone()], serde_json::json!({}), serde_json::json!({}), 0);
    let head = Head::new(Arc::clone(&store));
    let unpinned = head.session(None, 64 << 20).await.unwrap().unwrap();
    let fixed = head
        .session(Some(&sp_runtime::generic::BlockId::Number(0)), 64 << 20)
        .await
        .unwrap()
        .unwrap();
    append(&store, &mut authority, &headers[1], &state, &state);
    let sessions = [(unpinned, 1), (fixed, 0)];
    for (session, expected) in sessions {
        let stream = session
            .stream("SELECT max(number) AS head FROM blocks", ParamValues::List(Vec::new()))
            .await
            .unwrap();
        let status: serde_json::Value =
            serde_json::from_str(&stream.schema().metadata()["shukuzo.status"]).unwrap();
        assert_eq!(status["head"]["number"], expected);
        let rows: Vec<arrow::array::RecordBatch> = stream.try_collect().await.unwrap();
        assert_eq!(
            arrow::array::as_primitive_array::<arrow::datatypes::UInt32Type>(rows[0].column(0))
                .value(0),
            expected
        );
    }
}

#[tokio::test]
async fn a_value_past_its_type_is_the_statements_refusal() {
    let (_directory, store, _, _) = crate::history::tests::store(1, None);
    let head = store.authority_set().head().unwrap().clone();
    let session = Session::new(&Head::new(Arc::clone(&store)), head, 64 << 20).await.unwrap();
    let error = async {
        let rows = session
            .stream("SELECT CAST(1000 AS DECIMAL(3,0))", ParamValues::List(Vec::new()))
            .await?;
        rows.try_collect::<Vec<_>>().await
    }
    .await
    .unwrap_err();
    let refused = tonic::Status::from(crate::error::wording(&error));
    assert_eq!(refused.code(), tonic::Code::InvalidArgument, "{error}");
}

#[test]
fn statement_bytes_are_bounded_before_tokenizing() {
    let state = SessionStateBuilder::new().build();
    let limit = crate::session::MAX_STATEMENT_BYTES;
    let exact = format!("SELECT 1{}", " ".repeat(limit - "SELECT 1".len()));
    assert_eq!(exact.len(), limit);
    let _ = crate::session::statement(&state, &exact).unwrap();
    for sql in [format!("{exact} "), "1+".repeat(2 << 20)] {
        let error = crate::session::statement(&state, &sql).unwrap_err();
        let refused = tonic::Status::from(crate::error::wording(&error));
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "length {}", sql.len());
        assert_eq!(
            refused.message(),
            format!(
                "the statement is {} bytes; a statement has at most {limit}. Pass long values as parameters.",
                sql.len()
            )
        );
    }
}

/// A number literal with an exponent reads as the digits it denotes, so no literal has a negative
/// scale; one past 76 digits is refused with `DataFusion`'s precision text.
#[test]
fn number_literals_read_positionally() {
    let widest = format!("1{:0<75}.", "");
    for (literal, expected) in [
        ("1e9", "1000000000."),
        ("1.5E+10", "15000000000."),
        ("1E+3", "1000."),
        (".5e3", "500."),
        ("1.e9", "1000000000."),
        ("0e5", "0."),
        ("1e-3", "1e-3"),
        ("1.50e1", "1.50e1"),
        ("1.5", "1.5"),
        ("123", "123"),
        ("1e75", widest.as_str()),
    ] {
        let mut text = String::from(literal);
        crate::session::positional(&mut text).unwrap();
        assert_eq!(text, expected, "{literal}");
    }
    for literal in ["1e76", "1e77", "1e99999999999999999999"] {
        let error = crate::session::positional(&mut String::from(literal)).unwrap_err();
        assert_eq!(
            format!("{error}"),
            format!(
                "This feature is not implemented: Decimal precision of {literal} exceeds the maximum supported precision: 76"
            )
        );
    }
}

/// Statements at the token bound plan on a planning worker's stack and run on Tokio's default
/// 2 MiB worker stack, which the node's runtime keeps: a left-deep sum, a left-deep division,
/// a disjunction, and parentheses and `CASE` nested to the parser's depth limit. Scalar
/// subqueries nested to that limit are refused by the planning bound before planning.
#[test]
fn token_bound_statements_run_on_the_serving_stacks() {
    fn tokens(sql: &str) -> usize {
        Tokenizer::new(&GenericDialect {}, sql)
            .tokenize()
            .unwrap()
            .into_iter()
            .filter(|token| !matches!(token, Token::Whitespace(_)))
            .count()
    }

    let bound = crate::session::MAX_STATEMENT_TOKENS;
    let at_bound = |head: &str, step: &str, tail: &str| {
        let steps = (bound - tokens(&format!("{head}{tail}"))) / tokens(step);
        format!("{head}{}{tail}", step.repeat(steps))
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_stack_size(2 << 20)
        .enable_all()
        .build()
        .unwrap();
    let (_directory, store) = crate::history::tests::genesis_store(4);
    let at = store.authority_set().head().unwrap().clone();
    let head = Head::new(Arc::clone(&store)).with_planning_worker(planning_worker());
    runtime.block_on(async {
        let state = Session::new(&head, at.clone(), 64 << 20).await.unwrap().state;
        // The quotient keeps 16 fraction digits, then Arrow's 4 more per division up to 38.
        let mut statements = vec![
            (at_bound("SELECT 0", "+0", ""), String::from("0")),
            (at_bound("SELECT 1", "/1e9", ""), format!("0.{:0<38}", "")),
            (
                at_bound("SELECT number FROM blocks WHERE number=1", " OR number=0", ""),
                String::from("0"),
            ),
        ];
        for (opening, closing, refusal, answer) in [
            ("(", ")", "recursion limit exceeded", "0"),
            // Planning weighs a statement's nodes by 2 to the power of its subquery depth
            // (`planning.rs:31-36`).
            (
                "(SELECT ",
                ")",
                "recursion limit exceeded",
                "statement is too large: its expressions and relations, each counted twice for \
                 every level of subquery around it, come to more than 8192; write fewer of them \
                 or nest them less",
            ),
            // sqlparser 0.62 reads a `CASE` past the depth limit as a column named CASE
            // (`parser/mod.rs:1816-1824`), which leaves one END over.
            ("CASE WHEN true THEN ", " END", "Expected: end of statement, found: END", "0"),
        ] {
            let nested = |depth: usize| {
                at_bound(
                    &format!("SELECT {}0", opening.repeat(depth)),
                    "+0",
                    &closing.repeat(depth),
                )
            };
            let depth = (1..)
                .find(|depth| {
                    let Err(error) = crate::session::statement(&state, &nested(depth + 1)) else {
                        return false;
                    };
                    assert!(
                        matches!(error.find_root(), DataFusionError::SQL(source, _)
                            if format!("{source}").contains(refusal)),
                        "{error}"
                    );
                    true
                })
                .unwrap();
            statements.push((nested(depth), String::from(answer)));
        }
        for (sql, expected) in statements {
            assert!(tokens(&sql) <= bound);
            let session = Session::new(&head, at.clone(), 64 << 20).await.unwrap();
            let answer = tokio::spawn(async move {
                let rows = session.stream(&sql, ParamValues::List(Vec::new())).await?;
                rows.try_collect::<Vec<_>>().await
            })
            .await
            .unwrap();
            let answered = match answer {
                Ok(batches) => {
                    format!("{}", ScalarValue::try_from_array(batches[0].column(0), 0).unwrap())
                }
                Err(error) => crate::error::wording(&error).to_string(),
            };
            assert_eq!(answered, expected);
        }
    });
}

#[test]
fn a_refusal_says_what_holds_the_statement_and_which_reader_asked() {
    let pool: Arc<dyn MemoryPool> = Arc::new(Pool::new(64 << 20));
    let first = MemoryConsumer::new("history input").register(&pool);
    first.try_grow(21 << 20).unwrap();
    let second = MemoryConsumer::new("history input").register(&pool);
    second.try_grow(21 << 20).unwrap();
    let output = MemoryConsumer::new("state output").register(&pool);
    output.try_grow(20 << 20).unwrap();
    let refusal = output.try_grow(4 << 20).unwrap_err();
    assert_eq!(
        crate::error::wording(&refusal).to_string(),
        "the statement held 65011712 of the 67108864 bytes a statement holds, 44040192 of them in \
         history input, when state output asked for 4194304 more. Read fewer blocks or fewer \
         columns."
    );
    assert_eq!(pool.reserved(), 62 << 20);
}
