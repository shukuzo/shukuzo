//! Flight schema requests beside `DataFusion` physical planning and Arrow IPC encoding of the
//! same statement, plus encoding alone. Scalar expressions have no storage place. Set-up shares
//! one generated three-key state, declaration owner, connection, runtime and engine template. Descriptors and their transport extensions are prepared outside each count.
use arrow::datatypes::Schema;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::{SchemaAsIpc, SchemaResult};
use tonic::Request;

use crate::query::{self, Head};
use crate::{engine, small};

const ITERATIONS: u32 = 32;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let owner = Head::new(store);
    let runtime = &owner.runtime;
    let engine = engine::sessions();
    let direct = |sql: &str| {
        let schema = runtime.block_on(async {
            engine().sql(sql).await.unwrap().create_physical_plan().await.unwrap().schema()
        });
        SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default())).unwrap()
    };
    let server = owner.server();
    for fields in [1, 16, 256] {
        let columns = (0..fields)
            .map(|index| format!("{} AS value_{index}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {columns}");
        let request = || Request::new(query::descriptor(&sql));
        let expected = direct(&sql);
        let actual = runtime.block_on(server.get_schema(request())).unwrap().into_inner();
        assert_eq!(actual, expected);
        let schema = Schema::try_from(&expected).unwrap();
        let mut requests = (0..=ITERATIONS).map(|_| request()).collect::<Vec<_>>().into_iter();
        shukuzo_test_utils::bench::bench(
            &format!("describe {fields} scalar fields through Flight"),
            ITERATIONS,
            || runtime.block_on(server.get_schema(requests.next().unwrap())).unwrap().into_inner(),
        );
        shukuzo_test_utils::bench::bench(
            &format!("plan {fields} fields and encode their schema with DataFusion"),
            ITERATIONS,
            || direct(&sql),
        );
        shukuzo_test_utils::bench::bench(
            &format!("encode a schema of {fields} fields with Arrow"),
            ITERATIONS,
            || {
                SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default()))
                    .unwrap()
            },
        );
    }
}
