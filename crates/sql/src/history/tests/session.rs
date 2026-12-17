use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use datafusion::execution::SessionState;
use datafusion::prelude::SessionContext;
use futures::StreamExt as _;

use crate::history::tests;
use crate::session::Session;

#[tokio::test]
async fn unbound_table_functions_in_bound_constants_are_refused() {
    let (_directory, store, _, _) = tests::store(1, None);
    let session = tests::session(&store, 64 << 20).await;
    for sql in [
        "SELECT * FROM keys((SELECT block FROM blocks VERSION AS OF 4094 LIMIT 1))",
        "SELECT * FROM keys(current_date())",
    ] {
        let result = session.prepare(sql, Vec::new(), false).await;
        let error = result.map(|(plan, _)| plan).unwrap_err();
        assert!(
            error.to_string().contains("subquer") || error.to_string().contains("bound constants"),
            "{error}"
        );
    }
}

#[tokio::test]
async fn information_schema_uses_query_pool() {
    let (_directory, store, _, _) = tests::store(1, None);
    for table in ["routines", "parameters"] {
        let session = tests::session(&store, 1).await;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        let mut stream = session
            .stream(&format!("SELECT * FROM information_schema.{table}"), Vec::new())
            .await
            .unwrap();
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(
            matches!(error, datafusion::common::DataFusionError::ResourcesExhausted(_)),
            "{error}"
        );
        drop(stream);
        assert_eq!(pool.reserved(), 0);
    }
}

#[tokio::test]
async fn information_schema_uses_query_config() {
    let (_directory, store, _, _) = tests::store(1, None);
    let mut session = tests::session(&store, 64 << 20).await;
    session.state_mut().config_mut().options_mut().catalog.default_schema = "per_query".into();
    let mut stream = session.stream("SELECT DISTINCT routine_schema FROM information_schema.routines WHERE routine_name='ss58'", Vec::new()).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(batch.column(0).as_string::<i32>().value(0), "per_query");
}

/// A session registers `DataFusion`'s scalar functions whose results their arguments bound and no
/// other: one whose result a number in the statement sizes is an unknown function, refused while
/// planning, so `array_repeat(1, 2147483647)` builds nothing; a cast the statement writes to a
/// fixed-size type is refused the same way.
#[tokio::test]
async fn sessions_register_only_bounded_scalar_functions() {
    let (_directory, store, _, _) = tests::store(1, None);
    let session = tests::session(&store, 64 << 20).await;
    let registered: BTreeSet<&str> =
        session.state().scalar_functions().values().map(|function| function.name()).collect();
    let admitted: BTreeSet<&str> = crate::session::tests::SCALARS
        .into_iter()
        .chain(["ss58", "from_ss58", "range", "generate_series"])
        .collect();
    assert_eq!(registered, admitted);
    for sql in [
        "SELECT array_length(array_repeat(1, 2147483647))",
        "SELECT repeat('x', 1099511627776)",
        "SELECT arrow_try_cast(decode('00', 'hex'), 'FixedSizeBinary(2147483647)')",
        "SELECT arrow_cast(NULL, 'FixedSizeList(2147483647, Int32)')",
        "SELECT lpad('x', 2147483647)",
        "SELECT rpad('x', 2147483647)",
        "SELECT replace('xx', 'x', 'yy')",
        "SELECT regexp_replace('xx', 'x', 'yy')",
        "SELECT concat_ws('-', 'x', 'y')",
        "SELECT array_resize(make_array(1), 2147483647)",
        "SELECT array_replace_all(make_array(1), 1, 2)",
        "SELECT array_to_string(make_array(1, 2), '-')",
    ] {
        let error =
            session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(error.to_string().contains("Invalid function"), "{sql}: {error}");
    }
    for sql in [
        "SELECT CAST(NULL AS INT[2147483647])",
        "SELECT TRY_CAST(NULL AS INT[2][2147483647])",
        "SELECT 1 WHERE EXISTS (SELECT CAST(NULL AS INT[2]))",
        "SELECT * FROM (VALUES (NULL), (CAST(NULL AS INT[2147483647])))",
        "SELECT * FROM keys(CAST(NULL AS INT[2147483647]))",
        "PREPARE widths(INT[2]) AS SELECT $1",
        "CREATE TABLE widths (v INT[2]) AS VALUES (NULL)",
    ] {
        let error =
            session.prepare(sql, Vec::new(), false).await.map(|(plan, _)| plan).unwrap_err();
        assert!(error.to_string().contains("is not served"), "{sql}: {error}");
    }
    let mut stream = session
        .stream("SELECT count(*) AS count FROM generate_series(1, 3)", Vec::new())
        .await
        .unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
}

#[tokio::test]
async fn repeated_statement_preparation_preserves_function_registries() {
    let (_directory, store, _, _) = tests::store(1, None);
    let session = tests::session(&store, 64 << 20).await;
    let registries = |state: &SessionState| -> [BTreeSet<String>; 5] {
        [
            state.scalar_functions().keys().cloned().collect(),
            state.higher_order_functions().keys().cloned().collect(),
            state.aggregate_functions().keys().cloned().collect(),
            state.window_functions().keys().cloned().collect(),
            state.table_functions().keys().cloned().collect(),
        ]
    };
    drop(
        session
            .prepare(
                "SELECT routine_name FROM information_schema.routines LIMIT 0",
                Vec::new(),
                false,
            )
            .await
            .unwrap(),
    );
    let registered = registries(session.state());
    let pool = Arc::clone(&session.state().runtime_env().memory_pool);
    assert_eq!(pool.reserved(), 0);
    let queries = [
        "SELECT encode(decode('0102', 'hex'), 'hex') = '0102'",
        "SELECT count(*) = 3 AND min(r) = 1 AND max(r) = 3 FROM (SELECT row_number() OVER () AS r FROM generate_series(1, 3))",
        "SELECT count(*) = 3 FROM information_schema.routines WHERE routine_name IN ('ss58', 'count', 'row_number')",
    ];
    for statement in 0..64 {
        let sql = queries[statement % queries.len()];
        {
            let (plan, _captures) = session.prepare(sql, Vec::new(), false).await.unwrap();
            let physical = session.state().create_physical_plan(&plan).await.unwrap();
            let mut stream =
                datafusion::physical_plan::execute_stream(physical, session.state().task_ctx())
                    .unwrap();
            let batch = stream.next().await.unwrap().unwrap();
            assert_eq!(batch.num_rows(), 1, "statement {statement}: {sql}");
            assert_eq!(batch.num_columns(), 1, "statement {statement}: {sql}");
            let result = batch.column(0).as_boolean();
            assert_eq!(result.null_count(), 0, "statement {statement}: {sql}");
            assert!(result.value(0), "statement {statement}: {sql}");
            assert!(stream.next().await.is_none(), "statement {statement}: {sql}");
        }
        assert_eq!(registries(session.state()), registered, "statement {statement}: {sql}");
        assert_eq!(pool.reserved(), 0, "statement {statement}: {sql}");
    }
}

#[tokio::test]
async fn pushed_block_ranges_match_filtering_a_materialized_table() {
    let (_directory, store) = tests::genesis_store(7);
    let mut session = tests::session(&store, 64 << 20).await;
    let copied = SessionContext::new();
    let all = tests::rows(&mut session, "SELECT block, hash FROM blocks").await;
    let _ = copied.register_batch("blocks", all).unwrap();

    for (low, high) in [(0_u32, 0_u32), (0, 1), (1, 2), (2, 1), (u32::MAX, u32::MAX)] {
        for predicate in [
            format!("block BETWEEN {low} AND {high}"),
            format!("{low} <= block AND block < {high}"),
            format!("block > {high} OR block = {low}"),
            format!("block IS NULL OR NOT (block BETWEEN {low} AND {high})"),
        ] {
            let sql = format!("SELECT block, hash FROM blocks WHERE {predicate} ORDER BY block");
            let expected = tests::runtimes::collect(&copied, &sql).await;
            assert_eq!(tests::rows(&mut session, &sql).await, expected, "{predicate}");
        }
    }
}

/// The rows of `sql`, each value as the table form prints it.
async fn printed(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let batch = tests::rows(session, sql).await;
    (0..batch.num_rows())
        .map(|row| {
            batch
                .columns()
                .iter()
                .map(|column| arrow::util::display::array_value_to_string(column, row).unwrap())
                .collect()
        })
        .collect()
}

#[tokio::test]
async fn the_catalogue_describes_the_functions_it_binds() {
    let (_directory, store) = tests::genesis_store(1);
    let mut session = tests::session(&store, 64 << 20).await;
    let (plan, _) = session
        .prepare(
            "SELECT block FROM blocks UNION ALL SELECT block FROM chain.public.blocks",
            Vec::new(),
            false,
        )
        .await
        .unwrap();
    assert_eq!(plan.schema().fields().len(), 1);
    let routines = printed(
        &mut session,
        "SELECT routine_name FROM information_schema.routines \
         WHERE function_type = 'TABLE' AND routine_name IN ('events', 'keys') \
         ORDER BY routine_name",
    )
    .await;
    assert_eq!(routines, [["events"], ["keys"]]);
    let engine = printed(
        &mut session,
        "SELECT (SELECT count(*) > 0 FROM information_schema.parameters \
                 WHERE specific_name = 'ss58' AND parameter_mode = 'OUT') AS results, \
                (SELECT count(*) FROM information_schema.parameters \
                 WHERE specific_name = 'sum' AND parameter_mode = 'IN' AND rid = 0) AS taken, \
                (SELECT count(DISTINCT description) FROM information_schema.routines r \
                 WHERE r.routine_name = 'count') AS texts",
    )
    .await;
    assert_eq!(engine, [["true", "1", "1"]]);
    let mut stream = session.stream(
        "SELECT (SELECT count(*)>0 FROM blocks) \
         AND (SELECT count(*)=3 FROM information_schema.routines WHERE routine_name IN ('ss58','count','row_number')) \
         AND (SELECT count(*)>0 FROM information_schema.parameters WHERE specific_name='ss58') \
         AND (SELECT count(*)>0 FROM information_schema.parameters WHERE specific_name='sum') \
         AND (SELECT count(*)=2 FROM information_schema.routines WHERE function_type='TABLE' AND routine_name IN ('events','keys'))",
        Vec::new(),
    ).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert!(batch.column(0).as_boolean().value(0));
}

#[tokio::test]
async fn the_catalogue_lists_its_declared_relations() {
    let (_directory, store) = tests::demand::closed_history(
        &scale_info::meta_type::<u32>(),
        [7_u32.to_le_bytes().to_vec()],
    );
    let mut session = tests::session(&store, 64 << 20).await;
    let relations = printed(
        &mut session,
        "SELECT table_name FROM information_schema.tables \
         WHERE table_schema = 'public' ORDER BY table_name",
    )
    .await;
    assert_eq!(
        relations,
        [["blocks"], ["calls"], ["chains"], ["events"], ["extrinsics"], ["metadata"], ["runtimes"]]
    );
    let others = printed(
        &mut session,
        "SELECT table_schema, table_name FROM information_schema.tables \
         WHERE table_catalog = 'chain' AND table_schema = 'Measure' ORDER BY table_name",
    )
    .await;
    assert_eq!(others, [["Measure", "Writes"]]);
    let whole = tests::rows(&mut session, "SELECT * FROM information_schema.tables LIMIT 1").await;
    let names: Vec<_> = whole.schema().fields().iter().map(|field| field.name().clone()).collect();
    assert_eq!(names, ["table_catalog", "table_schema", "table_name", "table_type"]);
}

#[tokio::test]
async fn one_pass_builds_a_hash_join_for_a_filtered_cte() {
    let (_directory, store) = tests::demand::closed_history(
        &scale_info::meta_type::<u32>(),
        [7_u32.to_le_bytes().to_vec()],
    );
    let session = tests::session(&store, 64 << 20).await;
    let sql = "WITH f AS (SELECT r.routine_name, r.specific_name AS rs, p.parameter_name, p.specific_name AS ps FROM information_schema.routines r, information_schema.parameters p) SELECT routine_name, parameter_name FROM f WHERE rs = ps";
    let (plan, _) = tests::executed(&session, sql).await;
    let display = datafusion::physical_plan::displayable(plan.as_ref()).indent(true).to_string();
    assert!(display.contains("HashJoinExec"), "{display}");
    assert!(!display.contains("NestedLoopJoinExec"), "{display}");
}
