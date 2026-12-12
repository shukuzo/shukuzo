use crate::arguments;
use crate::history::tests::demand::closed_history;
use crate::history::tests::runtimes::collect;
use crate::history::tests::{rows, session, store};
use crate::session::{Head, Session, discovery};
use arrow::array::{Array as _, AsArray as _};
use datafusion::catalog::{CatalogProvider, CatalogProviderList, MemTable};
use datafusion::common::ParamValues;
use datafusion::common::config::Dialect;
use datafusion::execution::SessionState;
use datafusion::execution::context::SessionConfig;
use datafusion::prelude::SessionContext;
use futures::{StreamExt as _, TryStreamExt as _};
use std::collections::BTreeSet;
use std::sync::Arc;

fn registry_definitions(state: &SessionState) -> BTreeSet<usize> {
    state
        .scalar_functions()
        .iter()
        // DataFusion binds the time functions to the session's configuration at registration.
        .filter(|(name, definition)| {
            !matches!(name.as_str(), "variant" | "range" | "generate_series")
                && definition.inner().with_updated_config(state.config_options()).is_none()
        })
        .map(|(_, definition)| Arc::as_ptr(definition).addr())
        .chain(
            state
                .higher_order_functions()
                .values()
                .map(|definition| Arc::as_ptr(definition).addr()),
        )
        .chain(
            state.aggregate_functions().values().map(|definition| Arc::as_ptr(definition).addr()),
        )
        .chain(state.window_functions().values().map(|definition| Arc::as_ptr(definition).addr()))
        .chain(state.table_functions().values().map(|definition| Arc::as_ptr(definition).addr()))
        .collect()
}

#[tokio::test]
async fn runtime_services_are_built_once() {
    let (_directory, store, _, _) = store(1, None);
    let finalized = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let mut runtimes = Vec::new();
    for _ in 0..4 {
        let session = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
        runtimes.push(Arc::clone(session.state().runtime_env()));
    }
    let pools: BTreeSet<_> = runtimes
        .iter()
        .map(|runtime| Arc::as_ptr(&runtime.memory_pool).cast::<()>() as usize)
        .collect();
    assert_eq!(pools.len(), 4);
    for (name, owners) in [
        (
            "disk manager",
            runtimes
                .iter()
                .map(|runtime| Arc::as_ptr(&runtime.disk_manager) as usize)
                .collect::<BTreeSet<_>>(),
        ),
        (
            "cache manager",
            runtimes.iter().map(|runtime| Arc::as_ptr(&runtime.cache_manager) as usize).collect(),
        ),
        (
            "object store registry",
            runtimes
                .iter()
                .map(|runtime| Arc::as_ptr(&runtime.object_store_registry).cast::<()>() as usize)
                .collect(),
        ),
    ] {
        assert_eq!(owners.len(), 1, "{name}");
    }
}

#[tokio::test]
async fn sessions_share_configuration_independent_definitions_and_execution_omits_registries() {
    let (_directory, store, _, _) = store(1, None);
    let finalized = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let first = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
    let registered = registry_definitions(first.state());
    assert!(!registered.is_empty());
    for statement in 0..4 {
        let session = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
        let expected = first.state().scalar_functions();
        let actual = session.state().scalar_functions();
        assert_eq!(actual.len(), expected.len());
        for (name, definition) in expected {
            let installed = actual.get(name).unwrap();
            if matches!(name.as_str(), "variant" | "range" | "generate_series") {
                assert!(!Arc::ptr_eq(installed, definition));
            } else {
                assert_eq!(installed, definition, "{name}");
            }
        }
        assert_eq!(registry_definitions(session.state()), registered, "{statement}");
        let context = session.task_context();
        assert!(context.scalar_functions().is_empty());
        assert!(context.higher_order_functions().is_empty());
        assert!(context.aggregate_functions().is_empty());
        assert!(context.window_functions().is_empty());
    }
}

#[tokio::test]
async fn runtime_services_preserve_query_pools_and_answers() {
    let (_directory, store) = super::genesis_store(1);
    let finalized = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let mut session = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
    let full = rows(&mut session, "SELECT number FROM blocks").await;
    let mut config = SessionConfig::new();
    config.options_mut().sql_parser.dialect = Dialect::DuckDB;
    let reference = SessionContext::new_with_config(config);
    let _ = reference
        .register_table(
            "blocks",
            Arc::new(MemTable::try_new(full.schema(), vec![vec![full]]).unwrap()),
        )
        .unwrap();
    for bytes in [1 << 20, 64 << 20] {
        for sql in [
            "SELECT number, abs(CAST(number AS BIGINT)-4094) AS distance, sum(number) OVER () AS total, row_number() OVER (ORDER BY number DESC) AS position FROM blocks ORDER BY number",
            "SELECT number, array_transform(make_array(number), value -> value+1) AS incremented FROM blocks ORDER BY number",
            "SELECT count(*) AS count, sum(number) AS total FROM blocks",
        ] {
            let mut session = Session::new(&owner, finalized.clone(), bytes).await.unwrap();
            session.state_mut().config_mut().options_mut().sql_parser.dialect = Dialect::DuckDB;
            let pool = Arc::clone(&session.state().runtime_env().memory_pool);
            let stream = session.stream(sql, ParamValues::List(Vec::new())).await.unwrap();
            let batches: Vec<_> = stream.try_collect().await.unwrap();
            let oracle = sql.replace("sum(number)", "sum(CAST(number AS DECIMAL(28, 0)))");
            let expected = collect(&reference, &oracle).await;
            assert_eq!(
                arrow::compute::concat_batches(&expected.schema(), &batches).unwrap(),
                expected
            );
            drop(batches);
            assert_eq!(pool.reserved(), 0, "{sql}");
        }
    }
}

#[tokio::test]
async fn native_session_reuse_requires_release_of_the_previous_runtime() {
    let (_directory, store, _, _) = store(1, None);
    let finalized = store.authority_set().head().unwrap().clone();
    let owner = Head::new(Arc::clone(&store));
    let first = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
    let definition = Arc::clone(&first.state().scalar_functions()["to_timestamp"]);
    finish(first).await;

    let describing = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
    assert!(Arc::ptr_eq(&definition, &describing.state().scalar_functions()["to_timestamp"]));
    let schema =
        describing.schema("SELECT 1 AS value", ParamValues::List(Vec::new())).await.unwrap();
    assert_eq!(schema.fields().field(0).name(), "value");
    drop(schema);

    let reused = Session::new(&owner, finalized.clone(), 64 << 20).await.unwrap();
    assert!(Arc::ptr_eq(&definition, &reused.state().scalar_functions()["to_timestamp"]));
    let runtime = Arc::clone(reused.state().runtime_env());
    finish(reused).await;

    let fresh = Session::new(&owner, finalized, 64 << 20).await.unwrap();
    assert!(!Arc::ptr_eq(&runtime, fresh.state().runtime_env()));
    assert!(!Arc::ptr_eq(&definition, &fresh.state().scalar_functions()["to_timestamp"]));
}

async fn finish(session: Session) {
    let rows = session
        .stream("SELECT 1", ParamValues::List(Vec::new()))
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(rows.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), 1);
}

#[tokio::test]
async fn complete_task_context_preserves_information_schema_functions() {
    let (_directory, store, _, _) = store(1, None);
    let session = session(&store, 64 << 20).await;
    let mut stream = session.stream(
        "SELECT (SELECT count(*)=3 FROM information_schema.routines WHERE routine_name IN ('ss58','count','row_number')) AND (SELECT count(*)>0 FROM information_schema.parameters WHERE specific_name='ss58') AND (SELECT count(*)>0 FROM information_schema.parameters WHERE specific_name='sum')",
        ParamValues::List(Vec::new()),
    ).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert!(batch.column(0).as_boolean().value(0));
}

#[tokio::test]
async fn prepared_relations_need_one_catalog_lookup() {
    use core::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct Catalogs {
        declared: Arc<dyn CatalogProviderList>,
        reads: AtomicUsize,
    }

    impl CatalogProviderList for Catalogs {
        fn register_catalog(
            &self,
            name: String,
            catalog: Arc<dyn CatalogProvider>,
        ) -> Option<Arc<dyn CatalogProvider>> {
            self.declared.register_catalog(name, catalog)
        }

        fn catalog_names(&self) -> Vec<String> {
            self.declared.catalog_names()
        }

        fn catalog(&self, name: &str) -> Option<Arc<dyn CatalogProvider>> {
            let _ = self.reads.fetch_add(1, Ordering::Relaxed);
            self.declared.catalog(name)
        }
    }

    let (_directory, store) = super::genesis_store(1);
    let mut session = session(&store, 64 << 20).await;
    let catalogs = Arc::new(Catalogs {
        declared: Arc::clone(session.state().catalog_list()),
        reads: AtomicUsize::new(0),
    });
    session.state_mut().register_catalog_list(catalogs.clone());
    for sql in [
        "SELECT number FROM blocks",
        "SELECT number FROM blocks UNION ALL SELECT number FROM blocks",
        "SELECT number FROM blocks UNION ALL SELECT number FROM datafusion.public.blocks",
    ] {
        catalogs.reads.store(0, Ordering::Relaxed);
        let (plan, _) = session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
        assert_eq!(plan.schema().fields().len(), 1);
        assert_eq!(catalogs.reads.load(Ordering::Relaxed), 1, "{sql}");
    }
    let mut stream = session.stream(
        "SELECT (SELECT count(*) FROM blocks) AS blocks, (SELECT count(*) FROM information_schema.routines WHERE function_type='TABLE' AND routine_name IN ('table_changes','storage_diff','index')) AS functions",
        ParamValues::List(Vec::new()),
    ).await.unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert!(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0) > 0);
    assert_eq!(batch.column(1).as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
}

#[tokio::test]
async fn unbound_table_functions_in_bound_constants_are_refused() {
    let (_directory, store, _, _) = store(1, None);
    let session = session(&store, 64 << 20).await;
    let result = session.prepare(
        "SELECT * FROM table_changes('System.Number', (SELECT value FROM System.Number VERSION AS OF 4094))",
        ParamValues::List(Vec::new()),
        false,
    ).await;
    let error = result.map(|(plan, _)| plan).unwrap_err();
    assert!(
        error.to_string().contains("subquer") || error.to_string().contains("bound constants"),
        "{error}"
    );
}

#[tokio::test]
async fn information_schema_uses_query_pool() {
    let (_directory, store, _, _) = store(1, None);
    for table in ["routines", "parameters"] {
        let session = session(&store, 1).await;
        let pool = Arc::clone(&session.state().runtime_env().memory_pool);
        let mut stream = session
            .stream(
                &format!("SELECT * FROM information_schema.{table}"),
                ParamValues::List(Vec::new()),
            )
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
    let (_directory, store, _, _) = store(1, None);
    let mut session = session(&store, 64 << 20).await;
    session.state_mut().config_mut().options_mut().catalog.default_schema = "per_query".into();
    let mut stream = session.stream("SELECT DISTINCT routine_schema FROM information_schema.routines WHERE routine_name='ss58'", ParamValues::List(Vec::new())).await.unwrap();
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
    let (_directory, store, _, _) = store(1, None);
    let session = session(&store, 64 << 20).await;
    let registered: BTreeSet<&str> =
        session.state().scalar_functions().values().map(|function| function.name()).collect();
    let admitted: BTreeSet<&str> = crate::session::tests::SCALARS
        .into_iter()
        .chain(["ss58", "from_ss58", "variant", "range", "generate_series"])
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
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(error.to_string().contains("Invalid function"), "{sql}: {error}");
    }
    for sql in [
        "SELECT CAST(NULL AS INT[2147483647])",
        "SELECT TRY_CAST(NULL AS INT[2][2147483647])",
        "SELECT 1 WHERE EXISTS (SELECT CAST(NULL AS INT[2]))",
        "SELECT * FROM (VALUES (NULL), (CAST(NULL AS INT[2147483647])))",
        "SELECT * FROM table_changes('System.Account', CAST(NULL AS INT[2147483647]))",
        "PREPARE widths(INT[2]) AS SELECT $1",
        "CREATE TABLE widths (v INT[2]) AS VALUES (NULL)",
    ] {
        let error = session
            .prepare(sql, ParamValues::List(Vec::new()), false)
            .await
            .map(|(plan, _)| plan)
            .unwrap_err();
        assert!(error.to_string().contains("is not served"), "{sql}: {error}");
    }
    let mut stream = session
        .stream(
            "SELECT count(*) AS count FROM generate_series(1, 3)",
            ParamValues::List(Vec::new()),
        )
        .await
        .unwrap();
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0), 3);
}

#[tokio::test]
async fn repeated_statement_preparation_preserves_function_registries() {
    let (_directory, store, _, _) = store(1, None);
    let session = session(&store, 64 << 20).await;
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
                ParamValues::List(Vec::new()),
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
            let (plan, _captures) =
                session.prepare(sql, ParamValues::List(Vec::new()), false).await.unwrap();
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
    let (_directory, store) = super::genesis_store(7);
    let mut session = session(&store, 64 << 20).await;
    let copied = SessionContext::new();
    let all = rows(&mut session, "SELECT number, hash FROM blocks").await;
    let _ = copied.register_batch("blocks", all).unwrap();

    for (low, high) in [(0_u32, 0_u32), (0, 1), (1, 2), (2, 1), (u32::MAX, u32::MAX)] {
        for predicate in [
            format!("number BETWEEN {low} AND {high}"),
            format!("{low} <= number AND number < {high}"),
            format!("number > {high} OR number = {low}"),
            format!("number IS NULL OR NOT (number BETWEEN {low} AND {high})"),
        ] {
            let sql = format!("SELECT number, hash FROM blocks WHERE {predicate} ORDER BY number");
            let expected = collect(&copied, &sql).await;
            assert_eq!(rows(&mut session, &sql).await, expected, "{predicate}");
        }
    }
}

#[tokio::test]
async fn equal_table_function_arguments_share_one_prepared_provider() {
    use datafusion::common::tree_node::{TreeNode as _, TreeNodeRecursion};
    use datafusion::logical_expr::LogicalPlan;

    let (_directory, store, _, _) = store(1, None);
    let session = session(&store, 64 << 20).await;
    let (plan, _) = session
        .prepare(
            "SELECT key FROM storage_diff(4093, 4095) UNION ALL SELECT key FROM storage_diff(4092 + 1, 4095)",
            ParamValues::List(Vec::new()),
            false,
        )
        .await
        .unwrap();
    let mut inputs = Vec::new();
    let _ = plan
        .apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                inputs.push(datafusion::datasource::source_as_provider(&scan.source)?);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
    assert_eq!(inputs.len(), 2);
    assert!(Arc::ptr_eq(&inputs[0], &inputs[1]));
}

/// The rows of `sql`, each value as the table form prints it.
async fn printed(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    let batch = rows(session, sql).await;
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
    let (_directory, store, _, _) = store(1, None);
    let mut session = session(&store, 64 << 20).await;
    let mut functions: Vec<_> = arguments::described(arguments::executed(None)).collect();
    functions.sort_unstable_by_key(|function| function.name);
    // A session without an executor calls no runtime, and its catalogue lists no such call.
    let names = functions
        .iter()
        .map(|function| format!("'{}'", function.name))
        .chain(["'runtime_call'", "'view_function'"].map(String::from))
        .collect::<Vec<_>>()
        .join(", ");
    let described = printed(
        &mut session,
        &format!(
            "SELECT routine_name, description, syntax_example FROM information_schema.routines \
             WHERE routine_name IN ({names}) ORDER BY routine_name"
        ),
    )
    .await;
    let expected: Vec<_> = functions
        .iter()
        .map(|function| [function.name, function.text, function.example].map(String::from).to_vec())
        .collect();
    assert_eq!(described, expected);
    let parameters = printed(
        &mut session,
        &format!(
            "SELECT specific_name, ordinal_position, parameter_name, data_type, is_variadic \
             FROM information_schema.parameters \
             WHERE parameter_mode = 'IN' AND specific_name IN ({names}) ORDER BY 1, 2"
        ),
    )
    .await;
    let mut expected = Vec::new();
    for function in functions {
        let listed = function.positional.iter().chain(function.named);
        for (position, parameter) in listed.enumerate() {
            expected.push(vec![
                function.name.into(),
                format!("{}", position + 1),
                parameter.name.into(),
                parameter.kind.into(),
                format!("{}", parameter.variadic),
            ]);
        }
    }
    assert_eq!(parameters, expected);
    assert_eq!(
        parameters[4..7],
        [
            ["from_ss58", "1", "address", "Utf8", "false"],
            ["index", "1", "type_path", "Utf8", "false"],
            ["index", "2", "value", "Any", "false"],
        ]
    );
    // The engine's rows stay: its results, and its own functions with their own texts.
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
}

#[tokio::test]
async fn the_catalogue_says_what_a_row_of_each_relation_is() {
    let (_directory, store) =
        closed_history(&scale_info::meta_type::<u32>(), [7_u32.to_le_bytes().to_vec()]);
    let mut session = session(&store, 64 << 20).await;
    let relations = printed(
        &mut session,
        "SELECT table_name, description FROM information_schema.tables \
         WHERE table_schema = 'public' ORDER BY table_name",
    )
    .await;
    let mut expected: Vec<_> = discovery::RELATIONS
        .iter()
        .map(|&(name, text)| vec![String::from(name), String::from(text)])
        .collect();
    expected.push(vec![String::from("state"), String::new()]);
    assert_eq!(relations, expected);
    let [before, after] = discovery::ENTRY;
    let others = printed(
        &mut session,
        "SELECT tables.table_schema, t.description, \
                (SELECT count(*) FROM information_schema.tables \
                 WHERE description IS NULL AND table_schema <> 'information_schema') AS bare \
         FROM information_schema.tables JOIN information_schema.tables t USING (table_name) \
         WHERE t.table_schema = 'Measure' AND t.table_name = 'Writes' \
           AND tables.table_schema = 'Measure'",
    )
    .await;
    assert_eq!(
        others,
        [[String::from("Measure"), format!("{before}Measure.Writes{after}"), String::from("1")]]
    );
    let whole = rows(&mut session, "SELECT * FROM information_schema.tables LIMIT 1").await;
    let names: Vec<_> = whole.schema().fields().iter().map(|field| field.name().clone()).collect();
    assert_eq!(names, ["table_catalog", "table_schema", "table_name", "table_type", "description"]);
}
