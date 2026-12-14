//! Session construction, unread preparation and complete single-row answers, followed by
//! isolated native parser, binder, analyzer, optimizer and physical-planner costs. Native
//! inputs and services are prepared outside each window; those component lines are not additive
//! replacements for the complete SQL preparation line.

use arrow::array::RecordBatch;
use datafusion::common::ParamValues;
use datafusion::execution::context::SessionConfig;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::execution::session_state::SessionStateBuilder;
use shukuzo_sql::session::Head;

use crate::{memory, query, small};

const ITERATIONS: u32 = 32;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let owner = Head::new(store);
    let runtime = query::runtime();
    let session = || owner.session(None, memory::QUERY_BYTES).unwrap().unwrap();
    shukuzo_test_utils::bench::bench(
        "construct a SQL session and register its catalog",
        ITERATIONS,
        session,
    );
    let prepare = |sql: &str| {
        let session = session();
        runtime.block_on(session.execute(sql, ParamValues::List(Vec::new()))).unwrap()
    };
    let answer = |sql: &str| prepare(sql).collect::<Result<Vec<RecordBatch>, _>>().unwrap();

    let mut config = SessionConfig::new()
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    config.options_mut().optimizer.prefer_existing_sort = true;
    config.options_mut().optimizer.enable_round_robin_repartition = false;
    config.options_mut().optimizer.repartition_joins = false;
    config.options_mut().optimizer.repartition_aggregations = false;
    config.options_mut().optimizer.repartition_windows = false;
    config.options_mut().optimizer.repartition_sorts = false;
    config.options_mut().execution.sort_in_place_threshold_bytes = usize::MAX;
    let environment = RuntimeEnvBuilder::new()
        .with_memory_pool(memory::pool())
        .with_disk_manager_builder(
            DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled),
        )
        .with_metadata_cache_limit(0)
        .with_object_list_cache_limit(0)
        .with_file_statistics_cache_limit(0)
        .build_arc()
        .unwrap();
    let state = SessionStateBuilder::new_with_default_features()
        .with_config(config)
        .with_runtime_env(environment)
        .build();

    for (name, sql) in [
        ("constant", "SELECT 1 AS value"),
        ("one series row", "SELECT i FROM generate_series(1,1) AS g(i) ORDER BY i DESC"),
    ] {
        let actual = answer(sql);
        assert_eq!(actual.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        shukuzo_test_utils::bench::bench(
            &format!("prepare {name} to an unread SQL stream"),
            ITERATIONS,
            || prepare(sql),
        );
        shukuzo_test_utils::bench::bench(&format!("answer {name} through SQL"), ITERATIONS, || {
            answer(sql)
        });
        let statement =
            state.sql_to_statement(sql, &state.config_options().sql_parser.dialect).unwrap();
        let logical = runtime.block_on(state.statement_to_plan(statement.clone())).unwrap();
        let analyzed = state
            .analyzer()
            .execute_and_check(logical.clone(), state.config_options(), |_, _| {})
            .unwrap();
        let optimized = state.optimizer().optimize(analyzed.clone(), &state, |_, _| {}).unwrap();
        let physical = runtime
            .block_on(state.query_planner().create_physical_plan(&optimized, &state))
            .unwrap();
        assert_eq!(physical.schema().fields(), actual[0].schema().fields());

        shukuzo_test_utils::bench::bench(
            &format!("parse {name} with DataFusion"),
            ITERATIONS,
            || state.sql_to_statement(sql, &state.config_options().sql_parser.dialect).unwrap(),
        );
        shukuzo_test_utils::bench::bench(
            &format!("bind {name} with DataFusion"),
            ITERATIONS,
            || runtime.block_on(state.statement_to_plan(statement.clone())).unwrap(),
        );
        shukuzo_test_utils::bench::bench(
            &format!("analyze {name} with DataFusion"),
            ITERATIONS,
            || {
                state
                    .analyzer()
                    .execute_and_check(logical.clone(), state.config_options(), |_, _| {})
                    .unwrap()
            },
        );
        shukuzo_test_utils::bench::bench(
            &format!("optimize {name} with DataFusion"),
            ITERATIONS,
            || state.optimizer().optimize(analyzed.clone(), &state, |_, _| {}).unwrap(),
        );
        shukuzo_test_utils::bench::bench(
            &format!("physically plan {name} with DataFusion"),
            ITERATIONS,
            || {
                runtime
                    .block_on(state.query_planner().create_physical_plan(&optimized, &state))
                    .unwrap()
            },
        );
    }
}
