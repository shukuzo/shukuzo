//! Complete integer-range sorts across the native sort threshold. Construction of the store
//! and declaration owner is outside counts. Each operation constructs a session,
//! plans and consumes its complete descending answer.
//! Every size is checked against its independently generated descending integers before timing.

use arrow::array::AsArray as _;
use arrow::datatypes::Int64Type;
use shukuzo_sql::session::Head;

use crate::{query, small};

const ITERATIONS: u32 = 16;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let owner = Head::new(store);
    let answer = |sql: &str| {
        let session = owner.session(None, crate::memory::QUERY_BYTES).unwrap().unwrap();
        query::collect(session.execute(sql, Vec::new()).unwrap())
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
        shukuzo_test_utils::bench::bench(&format!("answer sort {rows} rows"), ITERATIONS, || {
            answer(&sql)
        });
    }
}
