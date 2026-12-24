//! Scalar statements beside `DataFusion` parsing, planning and consuming the same SQL. Each
//! reference call constructs its session from a shared template with a fresh 64 MiB pool and no
//! disk manager. With no relation input, storage place is immaterial.
use crate::query::{self, Head};
use crate::{engine, small};

const ITERATIONS: u32 = 50;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Head::new(store);
    let answer = |sql: &str| query::answer(&owner, &head, sql);
    let engine = engine::sessions();
    let engine_plan = |sql: &str| {
        owner.runtime.block_on(async {
            engine().sql(sql).await.unwrap().create_physical_plan().await.unwrap()
        })
    };
    let engine_answer = |sql: &str| {
        owner.runtime.block_on(async { engine().sql(sql).await.unwrap().collect().await.unwrap() })
    };
    for expressions in [1, 16, 256] {
        let columns = (0..expressions)
            .map(|index| format!("{} AS value_{index}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {columns}");
        let batches = answer(&sql);
        let expected = engine_answer(&sql);
        assert_eq!(batches[0].columns(), expected[0].columns());
        shukuzo_test_utils::bench::bench(
            &format!("plan {expressions} scalar expressions"),
            ITERATIONS,
            || query::plan(&owner, &head, &sql),
        );
        shukuzo_test_utils::bench::bench(
            &format!("plan {expressions} expressions with DataFusion"),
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
