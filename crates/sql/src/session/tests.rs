use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::common::{DataFusionError, ScalarValue};
use datafusion::execution::SessionState;
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{self, LogicalPlan};
use datafusion::prelude::SessionContext;
use datafusion::sql::sqlparser::dialect::GenericDialect;
use datafusion::sql::sqlparser::tokenizer::{Token, Tokenizer};
use futures::TryStreamExt as _;

use crate::session::{Head, Parameters, Relations, Session};
use crate::tables;

pub(crate) const SCALARS: [&str; 161] = [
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
    "timezone",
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
        &self.declared.tables
    }

    pub(crate) const fn state(&self) -> &SessionState {
        &self.state
    }

    pub(crate) async fn prepare(
        &self,
        sql: &str,
        parameters: Vec<datafusion::common::metadata::ScalarAndMetadata>,
        declarations: bool,
    ) -> Result<(LogicalPlan, Arc<tables::Statement>), DataFusionError> {
        let relations = if declarations { Relations::Declared } else { Relations::Named };
        let mut session = self.clone_for_planning();
        Ok(session.prepare_inner(sql, Parameters::Bound(parameters), relations).await?.unwrap())
    }

    pub(crate) fn state_mut(&mut self) -> &mut SessionState {
        self.reuse = None;
        &mut self.state
    }

    fn clone_for_planning(&self) -> Self {
        Self {
            state: self.state.clone(),
            control: Arc::clone(&self.control),
            information_schema: false,
            declared: Arc::clone(&self.declared),
            reuse: None,
            follow_head: false,
            runtimes: Arc::clone(&self.runtimes),
        }
    }
}

fn tokens(sql: &str) -> usize {
    Tokenizer::new(&GenericDialect {}, sql)
        .tokenize()
        .unwrap()
        .into_iter()
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .count()
}

/// The deepest statement the parser accepts and its refusal one level deeper.
fn nesting_limit<F: Fn(usize) -> String>(
    state: &SessionState,
    nested: F,
) -> (String, DataFusionError) {
    let mut depth = 0;
    let mut high = state.config_options().sql_parser.recursion_limit.get();
    while depth < high {
        let next = (depth + high).div_ceil(2);
        if crate::session::statement(state, &nested(next), 0).is_ok() {
            depth = next;
        } else {
            high = next - 1;
        }
    }
    let error = crate::session::statement(state, &nested(depth + 1), 0).unwrap_err();
    (nested(depth), error)
}

#[test]
fn token_bound_statements_fit_the_work_budget() {
    let bound = usize::from(crate::session::MAX_STATEMENT_TOKENS);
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
    let session = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
    let mut statements = vec![
        at_bound("SELECT 0", "+0", "", " v"),
        at_bound("SELECT block FROM blocks WHERE block=1", " OR block=0", "", ""),
        at_bound("SELECT block FROM blocks ORDER BY block", "+block", "", " DESC"),
        at_bound(
            "SELECT block FROM blocks WHERE block IN (SELECT block FROM blocks ORDER BY block",
            "+block",
            ")",
            "",
        ),
        at_bound("SELECT key_0 FROM changes.Ledger.Map WHERE block BETWEEN 1", "+0", " AND 2", ""),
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
        let (sql, error) = nesting_limit(&session.state, nested);
        assert!(
            matches!(error.find_root(), DataFusionError::SQL(source, _)
            if matches!(source.as_ref(), datafusion::sql::sqlparser::parser::ParserError::RecursionLimitExceeded)),
            "{error}"
        );
        statements.push(sql);
    }
    statements.push(format!("{}\n-- {}", statements[0], "0+".repeat(bound)));
    // reason: planning runs on a statement pool thread, so it gets that thread's stack.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(crate::flight::PLANNING_STACK_BYTES)
        .enable_all()
        .build()
        .unwrap();
    runtime
        .block_on(runtime.spawn(async move {
            for sql in statements {
                let mut planning_session = session.clone_for_planning();
                let (plan, _statement) = planning_session
                    .prepare_inner(&sql, Parameters::Bound(Vec::new()), Relations::Named)
                    .await
                    .unwrap()
                    .unwrap();
                let physical =
                    crate::session::execution::physical_plan(&planning_session.state, &plan)
                        .await
                        .unwrap();
                assert!(!physical.schema().fields().is_empty());
            }
        }))
        .unwrap();
}

#[tokio::test]
async fn admitted_subqueries_answer_like_copied_rows() {
    let (_directory, store) = crate::history::tests::genesis_store(16);
    let head = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let session = Session::try_new(&owner, head.clone(), 64 << 20).unwrap();
    let stream = session.stream("SELECT block FROM blocks", Vec::new()).await.unwrap();
    let schema = stream.schema();
    let batches: Vec<_> = stream.try_collect().await.unwrap();
    let table = datafusion::catalog::MemTable::try_new(schema, vec![batches]).unwrap();
    let reference = SessionContext::new();
    let _ = reference.register_table("blocks", Arc::new(table)).unwrap();
    let expression = core::iter::repeat_n("block", 256).collect::<Vec<_>>().join("+");
    let analytic =
        format!("SELECT (SELECT (SELECT (SELECT max({expression}) FROM blocks))) AS total");
    for sql in [
        "SELECT block, (SELECT max(block) FROM blocks) AS latest FROM blocks ORDER BY block",
        "SELECT block FROM blocks b WHERE EXISTS (SELECT 1 FROM blocks c WHERE c.block=b.block) ORDER BY block",
        "SELECT block FROM blocks WHERE block IN (SELECT block FROM blocks) ORDER BY block",
        "SELECT block FROM blocks WHERE block = ANY (SELECT block FROM blocks) ORDER BY block",
        "SELECT block FROM blocks WHERE block >= ALL (SELECT block FROM blocks) ORDER BY block",
        "WITH a AS (SELECT block FROM blocks), b AS (SELECT (SELECT max(block) FROM a) AS block) SELECT block FROM b",
        "WITH a AS (SELECT block FROM blocks), b AS (SELECT block FROM a UNION ALL SELECT block FROM a) SELECT block FROM b ORDER BY block",
        "WITH \"KeepCase\" AS (SELECT block FROM blocks) SELECT block FROM \"KeepCase\" ORDER BY block",
        "SELECT (SELECT NULLIF(block, block) FROM blocks WHERE false) AS absent",
        "SELECT (SELECT block FROM blocks WHERE false) AS absent",
    ]
    .into_iter()
    .chain(core::iter::once(analytic.as_str()))
    {
        let stream = Session::try_new(&owner, head.clone(), 64 << 20)
            .unwrap()
            .stream(sql, Vec::new())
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
}

#[tokio::test]
async fn repeated_projections_compose() {
    let (_directory, store) = crate::history::tests::genesis_store(1);
    let head = Head::new(store);
    for (sql, expected) in [
        ("SELECT n+1 AS n FROM (SELECT n+1 AS n FROM (SELECT 1 AS n))", 3),
        ("SELECT 1 AS n |> SELECT (n+2)+1 AS n |> SELECT n+2 AS n |> SELECT n+1 AS n", 7),
    ] {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let stream = session.stream(sql, Vec::new()).await.unwrap();
        let batches: Vec<_> = stream.try_collect().await.unwrap();
        assert_eq!(batches.len(), 1, "{sql}");
        assert_eq!(batches[0].num_rows(), 1, "{sql}");
        let value = ScalarValue::try_from_array(batches[0].column(0), 0).unwrap();
        assert_eq!(value, ScalarValue::Int64(Some(expected)), "{sql}");
    }
}

#[tokio::test]
async fn now_is_one_instant_per_statement() {
    let (_directory, store, _, _) = crate::history::tests::store(1, None);
    let head = Head::new(store);
    let read = async || {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let mut stream = session.stream("SELECT now() AS a, now() AS b", Vec::new()).await.unwrap();
        let batch = stream.try_next().await.unwrap().unwrap();
        assert_eq!(batch.column(0), batch.column(1));
        arrow::array::as_primitive_array::<arrow::datatypes::TimestampNanosecondType>(
            batch.column(0),
        )
        .value(0)
    };
    let first = read().await;
    assert!(read().await > first);
}

#[tokio::test]
async fn temporal_unpinned_execution_starts_at_the_current_head() {
    let code = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        shukuzo_test_support::runtime::pallets_metadata(Vec::new()),
    );
    let state = BTreeMap::from([(Vec::from(sp_storage::well_known_keys::CODE), code)]);
    let (_directory, store, headers, mut authority, _) = crate::history::tests::runtimes::setup(
        &[state.clone(), state.clone()],
        serde_json::json!({}),
        serde_json::json!({}),
        0,
    );
    let head = Head::new(Arc::clone(&store));
    let unpinned = head.session(None, 64 << 20).unwrap().unwrap();
    let fixed =
        head.session(Some(&sp_runtime::generic::BlockId::Number(0)), 64 << 20).unwrap().unwrap();
    crate::history::tests::runtimes::append(&store, &mut authority, &headers[1], &state, &state);
    let sessions = [(unpinned, 1), (fixed, 0)];
    for (session, expected) in sessions {
        let stream =
            session.stream("SELECT max(block) AS head FROM blocks", Vec::new()).await.unwrap();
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
    let session = Session::try_new(&Head::new(Arc::clone(&store)), head, 64 << 20).unwrap();
    let error = async {
        let rows = session.stream("SELECT CAST(1000 AS DECIMAL(3,0))", Vec::new()).await?;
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
    let limit = crate::session::max_statement_bytes();
    let exact = format!("SELECT 1{}", " ".repeat(limit - "SELECT 1".len()));
    assert_eq!(exact.len(), limit);
    let _ = crate::session::statement(&state, &exact, 0).unwrap();
    for sql in [format!("{exact} "), "1+".repeat(2 << 20)] {
        let error = crate::session::statement(&state, &sql, 0).unwrap_err();
        let refused = tonic::Status::from(crate::error::wording(&error));
        assert_eq!(refused.code(), tonic::Code::ResourceExhausted, "length {}", sql.len());
        assert_eq!(
            refused.message(),
            format!("the statement is {} bytes; a statement has at most {limit}.", sql.len())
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

/// Statements at the token bound plan and run on a statement pool thread's stack: a left-deep sum, a left-deep division,
/// a disjunction, and parentheses and `CASE` nested to the parser's depth limit. Scalar
/// subqueries nested to that limit are refused by the planning bound before planning.
#[test]
fn token_bound_statements_run_on_the_serving_stacks() {
    let bound = usize::from(crate::session::MAX_STATEMENT_TOKENS);
    let at_bound = |head: &str, step: &str, tail: &str| {
        let steps = (bound - tokens(&format!("{head}{tail}"))) / tokens(step);
        format!("{head}{}{tail}", step.repeat(steps))
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_stack_size(crate::flight::PLANNING_STACK_BYTES)
        .enable_all()
        .build()
        .unwrap();
    let (_directory, store) = crate::history::tests::genesis_store(4);
    let at = store.authority_set().head().unwrap().clone();
    let head = Head::new(Arc::clone(&store));
    runtime.block_on(async {
        let state = Session::try_new(&head, at.clone(), 64 << 20).unwrap().state;
        // The quotient keeps 16 fraction digits, then Arrow's 4 more per division up to 38.
        let mut statements = vec![
            (at_bound("SELECT 0", "+0", ""), String::from("0")),
            (at_bound("SELECT 1", "/1e9", ""), format!("0.{:0<38}", "")),
            (
                at_bound("SELECT block FROM blocks WHERE block=1", " OR block=0", ""),
                String::from("0"),
            ),
        ];
        for (opening, closing, refusal, answer) in [
            ("(", ")", "recursion limit exceeded", "0"),
            ("CASE WHEN true THEN ", " END", "Expected: end of statement, found: true", "0"),
        ] {
            let nested = |depth: usize| {
                at_bound(
                    &format!("SELECT {}0", opening.repeat(depth)),
                    "+0",
                    &closing.repeat(depth),
                )
            };
            let (sql, error) = nesting_limit(&state, nested);
            assert!(
                matches!(error.find_root(), DataFusionError::SQL(source, _)
                    if format!("{source}").contains(refusal)),
                "{error}"
            );
            statements.push((sql, String::from(answer)));
        }
        let nested_subquery = |depth: usize| {
            at_bound(&format!("SELECT {}0", "(SELECT ".repeat(depth)), "+0", &")".repeat(depth))
        };
        let (sql, error) = nesting_limit(&state, nested_subquery);
        assert!(
            matches!(
                error.find_root(),
                DataFusionError::External(source)
                    if matches!(
                        source.downcast_ref::<crate::error::SqlError>(),
                        Some(crate::error::SqlError::SubqueriesTooDeep)
                    )
            ),
            "{error}"
        );
        statements.push((sql, String::from("0")));
        for (sql, expected) in statements {
            assert!(tokens(&sql) <= bound);
            let session = Session::try_new(&head, at.clone(), 64 << 20).unwrap();
            let answer = tokio::spawn(async move {
                let rows = session.stream(&sql, Vec::new()).await?;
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
fn arguments_use_datafusion_constants() {
    let state = SessionContext::new().state();
    let options = state.config_options();
    let expressions = [
        logical_expr::lit(2_i64) + logical_expr::lit(5_i64),
        logical_expr::lit(7_i64) * logical_expr::lit(3_i64),
    ];
    let values = crate::relation::simplified(options, Vec::from(expressions)).unwrap();
    assert_eq!(values, [ScalarValue::Int64(Some(7)), ScalarValue::Int64(Some(21))]);
    for expression in [logical_expr::placeholder("$1"), logical_expr::col("row_value")] {
        let error = crate::relation::simplified(options, vec![expression]).unwrap_err();
        assert!(error.to_string().contains("bound constants"), "{error}");
    }
    for value in [
        ScalarValue::UInt8(Some(7)),
        ScalarValue::UInt16(Some(7)),
        ScalarValue::UInt32(Some(7)),
        ScalarValue::UInt64(Some(7)),
        ScalarValue::Int8(Some(7)),
        ScalarValue::Int16(Some(7)),
        ScalarValue::Int32(Some(7)),
        ScalarValue::Int64(Some(7)),
    ] {
        assert_eq!(crate::relation::number(&value).unwrap(), 7);
    }
    for value in [
        ScalarValue::Int64(Some(-1)),
        ScalarValue::UInt32(None),
        ScalarValue::Float64(Some(7.0)),
        ScalarValue::Utf8(Some("7".into())),
    ] {
        let error = crate::relation::number(&value).unwrap_err();
        assert!(error.to_string().contains("expected a nonnegative integer constant"), "{error}");
    }
    for zone in ["UTC", "America/Los_Angeles"] {
        let context = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .set_str("datafusion.execution.time_zone", zone),
        );
        let mut state = context.state();
        state.execution_props_mut().query_execution_start_time =
            Some("1970-01-01T00:00:00Z".parse().unwrap());
        let expressions = [datafusion::functions::datetime::expr_fn::current_date()];
        let error = crate::relation::simplified(state.config_options(), Vec::from(expressions))
            .unwrap_err();
        assert!(error.to_string().contains("bound constants"), "{error}");
    }
}

#[tokio::test]
async fn deferred_prepare_returns_session_state() {
    let (_directory, store) = crate::history::tests::genesis_store(2);
    let head = Head::new(store);
    let declared = head.declared(None).unwrap().unwrap();
    let start = || {
        let pool: Arc<dyn datafusion::execution::memory_pool::MemoryPool> =
            Arc::new(crate::session::pool::Pool::new(64 << 20));
        let offered = Arc::as_ptr(&pool);
        let session = head.served(&declared, pool).unwrap();
        let reused = !core::ptr::eq(offered, Arc::as_ptr(session.control().pool()));
        (session, reused)
    };
    let (first, first_reused) = start();
    assert!(!first_reused);
    assert!(first.schemas("SELECT * FROM blocks VERSION AS OF $1", None).await.unwrap().is_none());
    let (second, second_reused) = start();
    assert!(second_reused);
    assert!(second.schemas("SELECT * FROM blocks VERSION AS OF $1", None).await.unwrap().is_none());
}

#[tokio::test]
async fn floating_and_decimal_operands_coerce_to_float64() {
    let (_directory, store) = crate::history::tests::genesis_store(1);
    let head = Head::new(store);
    let scalar = async |sql: &str| {
        let session = head.session(None, 64 << 20).unwrap().unwrap();
        let stream = session.stream(sql, Vec::new()).await.unwrap();
        let batches: Vec<arrow::array::RecordBatch> = stream.try_collect().await.unwrap();
        ScalarValue::try_from_array(batches[0].column(0), 0).unwrap()
    };
    let big = "11839599058664509";
    for sql in [
        format!("SELECT NULLIF(CAST({big} AS DOUBLE), 0.0)"),
        format!(
            "SELECT CAST(1000000000000000 AS DOUBLE) * 100.0 / NULLIF(CAST({big} AS DOUBLE), 0.0)"
        ),
        format!("SELECT 1.0 / NULLIF(CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT 1 / NULLIF(CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT 1.0 / CASE WHEN false THEN 0.0 ELSE CAST({big} AS DOUBLE) END"),
        format!(
            "SELECT SUM(v) / NULLIF(t, 0.0) FROM (SELECT 1.0 AS v, CAST({big} AS DOUBLE) AS t) GROUP BY NULLIF(t, 0.0)"
        ),
        format!("SELECT COALESCE(CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT CASE WHEN true THEN CAST({big} AS DOUBLE) ELSE 0.0 END"),
        format!("SELECT GREATEST(CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT LEAST(CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT NVL2(1, CAST({big} AS DOUBLE), 0.0)"),
        format!("SELECT NVL2(CAST({big} AS DOUBLE), 1.0, 2.0)"),
    ] {
        let value = scalar(&sql).await;
        assert!(matches!(value, ScalarValue::Float64(Some(_))), "{sql}: {value:?}");
    }
    for (sql, expected) in [
        (format!("SELECT CAST({big} AS DOUBLE) > 0.0"), true),
        (format!("SELECT CAST({big} AS DOUBLE) BETWEEN 0.0 AND 1e20"), true),
        (format!("SELECT CAST({big} AS DOUBLE) IN (0.0, 1.0)"), false),
        (format!("SELECT CASE CAST({big} AS DOUBLE) WHEN 0.0 THEN false ELSE true END"), true),
        (String::from("SELECT 1.5 > 1.0"), true),
    ] {
        assert_eq!(scalar(&sql).await, ScalarValue::Boolean(Some(expected)), "{sql}");
    }
    for sql in [
        "SELECT 1 / 1e9",
        "SELECT CAST(1 AS DECIMAL(10, 2)) + 0.0",
        "SELECT COALESCE(CAST(1 AS DECIMAL(10, 2)), 0.0)",
        "SELECT NVL2(1, 1.0, 2.0)",
    ] {
        let value = scalar(sql).await;
        assert!(
            matches!(value.data_type(), arrow::datatypes::DataType::Decimal128(..)),
            "{sql}: {:?}",
            value.data_type()
        );
    }
}
