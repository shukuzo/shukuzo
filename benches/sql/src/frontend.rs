//! Plans and complete single-row answers, followed by isolated `DataFusion` parser, binder,
//! analyzer, optimizer and physical-planner costs. Native inputs and services are prepared
//! outside each window; those component lines are not additive replacements for the complete
//! SQL plan line.

use arrow::array::RecordBatch;

use crate::query::{self, Head};
use crate::{engine, small};

const ITERATIONS: u32 = 32;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Head::new(store);
    let runtime = &owner.runtime;
    let answer = |sql: &str| query::answer(&owner, &head, sql);
    let state = engine::sessions()().state();

    for (name, sql) in [
        ("constant", "SELECT 1 AS value"),
        ("one series row", "SELECT i FROM generate_series(1,1) AS g(i) ORDER BY i DESC"),
    ] {
        let actual = answer(sql);
        assert_eq!(actual.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        shukuzo_test_utils::bench::bench(&format!("plan {name} through SQL"), ITERATIONS, || {
            query::plan(&owner, &head, sql)
        });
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
