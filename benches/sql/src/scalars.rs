//! Scalar statements beside `DataFusion` parsing, planning and consuming the same SQL. Each call
//! constructs its session from a shared template with a fresh 64 MiB pool and no disk manager.
//! Set-up bootstraps one generated block with three state keys and no imported successors;
//! its declaration owner, runtime, engine template and statement strings are shared. A stream
//! preparation includes physical planning. With no relation input, storage place is immaterial.
//! The engine template keeps the upstream scalar functions SQL's information schema declares.
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use futures::TryStreamExt as _;
use shukuzo_sql::session::Head;

use crate::{functions, query, small};

const ITERATIONS: u32 = 50;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Head::new(store);
    let runtime = query::runtime();
    let plan = |sql: &str| query::plan(&runtime, &owner, &head, sql);
    let answer = |sql: &str| query::collect(&runtime, plan(sql));
    let enabled = functions::names(&answer(functions::SQL));
    let mut config = SessionConfig::new()
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    let mut template = SessionStateBuilder::new_with_default_features().with_config(config);
    functions::retain(&mut template, &enabled);
    let engine =
        || functions::context(|| template.clone().with_session_id(format!("{:x}", head.hash())));
    let engine_plan = |sql: &str| {
        runtime.block_on(async { engine().sql(sql).await.unwrap().execute_stream().await.unwrap() })
    };
    let engine_answer =
        |sql: &str| runtime.block_on(engine_plan(sql).try_collect::<Vec<_>>()).unwrap();
    functions::assert_matching(&engine(), &enabled);
    for expressions in [1, 16, 256] {
        let columns = (0..expressions)
            .map(|index| format!("{} AS value_{index}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {columns}");
        let batches = answer(&sql);
        let expected = engine_answer(&sql);
        assert_eq!(batches.len(), 1);
        assert_eq!(expected.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(batches[0].num_columns(), expressions);
        assert_eq!(batches[0].columns(), expected[0].columns());
        shukuzo_test_utils::bench::bench(
            &format!("plan {expressions} scalar expressions to a stream"),
            ITERATIONS,
            || plan(&sql),
        );
        shukuzo_test_utils::bench::bench(
            &format!("prepare {expressions} expressions with DataFusion"),
            ITERATIONS,
            || engine_plan(&sql),
        );
        shukuzo_test_utils::bench::bench(
            &format!("answer {expressions} scalar expressions"),
            ITERATIONS,
            || answer(&sql),
        );
        shukuzo_test_utils::bench::bench(
            &format!("evaluate {expressions} expressions with DataFusion"),
            ITERATIONS,
            || engine_answer(&sql),
        );
    }
}
