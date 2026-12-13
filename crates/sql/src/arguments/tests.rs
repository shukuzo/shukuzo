use crate::arguments;
use crate::session::discovery;
use datafusion::common::{ParamValues, ScalarValue};
use datafusion::logical_expr::placeholder;
use datafusion::prelude::{SessionContext, col, lit};

#[test]
fn arguments_use_datafusion_constants() {
    let state = SessionContext::new().state();
    let expressions = [lit(2_i64) + lit(5_i64), lit(7_i64) * lit(3_i64)];
    let values = arguments::simplified(&state, Vec::from(expressions)).unwrap();
    assert_eq!(values, [ScalarValue::Int64(Some(7)), ScalarValue::Int64(Some(21))]);
    let missing = arguments::simplified(&state, vec![placeholder("$1")]).unwrap_err();
    assert!(missing.to_string().contains("bound constants"), "{missing}");
    let error = arguments::simplified(&state, vec![col("row_value")]).unwrap_err();
    assert!(error.to_string().contains("bound constants"), "{error}");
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
        assert_eq!(arguments::number(&value).unwrap(), 7);
    }
    for value in [
        ScalarValue::Int64(Some(-1)),
        ScalarValue::UInt32(None),
        ScalarValue::Float64(Some(7.0)),
        ScalarValue::Utf8(Some("7".into())),
    ] {
        let error = arguments::number(&value).unwrap_err();
        assert!(error.to_string().contains("expected a nonnegative integer constant"), "{error}");
    }
}

#[test]
fn execution_time_is_not_a_schema_constant() {
    for zone in ["UTC", "America/Los_Angeles"] {
        let context = SessionContext::new_with_config(
            datafusion::prelude::SessionConfig::new()
                .set_str("datafusion.execution.time_zone", zone),
        );
        let mut state = context.state();
        state.execution_props_mut().query_execution_start_time =
            Some("1970-01-01T00:00:00Z".parse().unwrap());
        let expressions = [datafusion::functions::datetime::expr_fn::current_date()];
        let error = arguments::simplified(&state, Vec::from(expressions)).unwrap_err();
        assert!(error.to_string().contains("bound constants"), "{error}");
    }
}

#[derive(Debug)]
struct BoundCall;

impl datafusion::catalog::TableFunctionImpl for BoundCall {
    fn call_with_args(
        &self,
        _: datafusion::catalog::TableFunctionArgs<'_, '_>,
    ) -> datafusion::common::Result<std::sync::Arc<dyn datafusion::catalog::TableProvider>> {
        panic!("binding does not call the provider")
    }
}

#[test]
fn call_bounds_are_keyed_by_authored_occurrence() {
    let mut state = SessionContext::new().state();
    state.register_udtf("runtime_call", std::sync::Arc::new(BoundCall));
    state.register_udtf("view_function", std::sync::Arc::new(BoundCall));
    let sql = crate::session::statement(
        &state,
        "WITH x AS (SELECT block AS height, value FROM runtime_call('A','B')) \
         SELECT x.value FROM x \
         JOIN runtime_call('A','B') AS b(height, instant, value) ON b.height = 5 \
         JOIN view_function('A','B') AS v(height, instant, block) ON v.height BETWEEN 8 AND 10 AND v.block = 0 \
         WHERE x.height = 3",
    )
    .unwrap();
    let values = ParamValues::List(Vec::new());
    let (_, bound) = crate::session::planning::Planning::controlled_statement(
        &sql,
        std::sync::Arc::new(crate::session::control::StatementControl::default()),
        Some(arguments::Arguments::new(&state, None, &values, 0, &|| unreachable!())),
    )
    .unwrap();
    let scopes: Vec<_> =
        bound.calls.iter().map(|call| (&call.block_bounds, call.locations.len())).collect();
    assert_eq!(scopes, [(&Some(3..=3), 1), (&Some(5..=5), 1), (&Some(8..=10), 1)]);
}

#[test]
fn runtime_call_inputs_and_named_block_arguments_share_parameter_binding() {
    use datafusion::sql::sqlparser::ast::{self, Expr, Value};
    use datafusion::sql::sqlparser::parser::Parser;

    let state = SessionContext::new().state();
    let sql = Parser::parse_sql(
        &datafusion::sql::sqlparser::dialect::GenericDialect,
        "SELECT * FROM runtime_call('Example', 'read', $1 + 1, block_end => $3, block_start => $2)",
    )
    .unwrap();
    let [ast::Statement::Query(query)] = sql.as_slice() else { panic!("expected one query") };
    let ast::SetExpr::Select(select) = query.body.as_ref() else { panic!("expected one select") };
    let (_, args, _) = arguments::table_function(&select.from[0].relation).unwrap();
    let parameters = ParamValues::from(vec![
        ScalarValue::Int64(Some(7)),
        ScalarValue::UInt32(Some(100)),
        ScalarValue::UInt32(Some(102)),
    ]);
    let mut binder = arguments::Arguments::new(&state, None, &parameters, 0, &|| unreachable!());
    for name in ["$1", "$2", "$3"] {
        binder.expression(&Expr::Value(Value::Placeholder(String::from(name)).into())).unwrap();
    }
    let values = binder.values("runtime_call", arguments::CALLS.first(), args).unwrap();
    assert_eq!(
        values,
        [
            ScalarValue::Utf8(Some(String::from("Example"))),
            ScalarValue::Utf8(Some(String::from("read"))),
            ScalarValue::Int64(Some(8)),
            ScalarValue::UInt32(None),
            ScalarValue::UInt32(Some(100)),
            ScalarValue::UInt32(Some(102)),
        ]
    );
}

#[test]
fn timestamp_and_block_arguments_name_the_same_call() {
    let (_directory, store) = crate::history::tests::genesis_store(0);
    let mut state = SessionContext::new().state();
    let parameters = ParamValues::List(Vec::new());
    let clock = || Ok(store.read_view().clock().unwrap());
    for name in ["runtime_call", "view_function"] {
        state.register_udtf(name, std::sync::Arc::new(BoundCall));
        let bind = |argument: &str| {
            let text = format!("SELECT value FROM {name}('A', 'B', {argument})");
            let sql = crate::session::statement(&state, &text).unwrap();
            let (_, bound) = crate::session::planning::Planning::controlled_statement(
                &sql,
                std::sync::Arc::new(crate::session::control::StatementControl::default()),
                Some(arguments::Arguments::new(&state, None, &parameters, 2, &clock)),
            )?;
            let [call] = bound.calls.as_slice() else { panic!("one call") };
            let arguments::Source::Function { name: _, values } = &call.source else {
                panic!("a function")
            };
            Ok::<_, datafusion::common::DataFusionError>(values.clone())
        };
        let time = "timestamp => '1970-01-01T00:00:01.999999999Z'";
        assert_eq!(bind(time).unwrap(), bind("block => 1").unwrap());
        assert!(
            bind(&format!("block => 1, {time}"))
                .unwrap_err()
                .to_string()
                .contains("repeated argument")
        );
    }
}

/// The guide's tables are the catalogue's texts, row for row.
#[test]
fn the_guide_lists_the_catalogue_s_texts() {
    let guide = include_str!("../../../../docs/QUERYING.md");
    let section = guide
        .split("\n## ")
        .find(|section| section.starts_with("Relations and functions\n"))
        .unwrap();
    let listed: Vec<_> = section.lines().filter(|line| line.starts_with("| `")).collect();
    let [before, after] = discovery::ENTRY;
    let mut expected = vec![format!("| `Pallet.Entry` | {before}Pallet.Entry{after} |")];
    for (name, text) in discovery::RELATIONS {
        expected.push(format!("| `{name}` | {text} |"));
    }
    for function in arguments::described(&arguments::CALLS) {
        let arguments::Function { name, positional: _, named: _, text, example } = function;
        expected.push(format!("| `{name}` | {text} | `{example}` |"));
    }
    assert_eq!(listed, expected);
}
