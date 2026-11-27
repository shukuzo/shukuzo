//! Complete integer-range sorts across the native sort threshold. Construction of the store,
//! declaration owner, received planning worker, Tokio runtime and serving semaphores is outside
//! counts. Each operation constructs a session, plans and consumes its complete descending answer.
//! Every size is checked against its independently generated descending integers before timing.

use crate::memory::QUERY_BYTES;
use crate::{query, small};
use arrow::array::AsArray as _;
use arrow::datatypes::Int64Type;
use shukuzo_sql::session::Head;
use shukuzo_sql::session::control::{PlanningWorker, StatementControl};
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;
use tokio::sync::Semaphore;

const ITERATIONS: u32 = 16;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let planning = Arc::new(
        rayon::ThreadPoolBuilder::new()
            .num_threads(1)
            .stack_size(8 << 20)
            .thread_name(|index| format!("sort-plan-{index}"))
            .build()
            .unwrap(),
    );
    let owner =
        Head::new(store).with_planning_worker(PlanningWorker::new(move |job| planning.spawn(job)));
    let runtime = query::runtime();
    let process = Arc::new(Semaphore::new(1));
    let connection = Arc::new(Semaphore::new(1));
    let answer = |sql: &str| {
        let reader = runtime.block_on(async {
            let session = owner.session(None, QUERY_BYTES).await.unwrap().unwrap().with_control(
                StatementControl::new(Some((Arc::clone(&process), Arc::clone(&connection)))),
            );
            query::execute(session, sql).await.unwrap()
        });
        query::drain(reader)
    };
    for rows in [1_i64, 8, 32, 8192, 65_536, 131_072, 200_000, 1_000_000] {
        let sql = format!("SELECT i FROM generate_series(1,{rows}) AS g(i) ORDER BY i DESC");
        let actual = answer(&sql);
        assert!(
            actual
                .iter()
                .all(|batch| batch.num_columns() == 1 && batch.column(0).null_count() == 0)
        );
        assert!(
            actual
                .iter()
                .flat_map(|batch| batch
                    .column(0)
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .copied())
                .eq((1..=rows).rev())
        );
        assert_eq!(process.available_permits(), 1);
        assert_eq!(connection.available_permits(), 1);
        bench(&format!("answer sort {rows} rows"), ITERATIONS, || answer(&sql));
    }
}
