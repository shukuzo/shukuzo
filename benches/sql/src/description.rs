//! Flight schema requests beside `DataFusion` physical planning and Arrow IPC encoding of the
//! same statement, plus encoding alone. Scalar expressions have no storage place. Set-up shares
//! one generated three-key state, declaration owner, connection, runtime and function-filtered
//! engine template. Descriptors and their transport extensions are prepared outside each count.
use crate::{functions, memory, query, small};

use arrow::datatypes::Schema;
use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightDescriptor, SchemaAsIpc, SchemaResult};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::prelude::SessionConfig;
use prost::Message as _;
use shukuzo_sql::flight::{Clock, Connection, Server};
use shukuzo_sql::session::Head;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;
use std::time::SystemTime;
use tonic::Request;

const ITERATIONS: u32 = 32;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Arc::new(Head::new(store));
    let runtime = query::runtime();
    let declared = query::plan(&runtime, &owner, &head, functions::SQL);
    let enabled = functions::names(&query::collect(&runtime, declared));
    let mut config = SessionConfig::new()
        .with_information_schema(false)
        .with_create_default_catalog_and_schema(false);
    config.options_mut().sql_parser.parse_float_as_decimal = true;
    let mut template = SessionStateBuilder::new_with_default_features().with_config(config);
    functions::retain(&mut template, &enabled);
    let engine =
        || functions::context(|| template.clone().with_session_id(format!("{:x}", head.hash())));
    functions::assert_matching(&engine(), &enabled);
    let direct = |sql: &str| {
        let schema = runtime.block_on(async {
            engine().sql(sql).await.unwrap().create_physical_plan().await.unwrap().schema()
        });
        SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default())).unwrap()
    };
    let server = Server::new(Arc::clone(&owner), memory::QUERY_BYTES, 2, None);
    let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
    let clock = Clock::new(|| SystemTime::UNIX_EPOCH);
    for fields in [1, 16, 256] {
        let columns = (0..fields)
            .map(|index| format!("{} AS value_{index}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {columns}");
        let descriptor = FlightDescriptor::new_cmd(
            CommandStatementQuery { query: sql.clone(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        );
        let request = || {
            let mut request = Request::new(descriptor.clone());
            let _ = request.extensions_mut().insert(Arc::clone(&connection));
            let _ = request.extensions_mut().insert(clock.clone());
            request
        };
        let expected = direct(&sql);
        let actual = runtime.block_on(server.get_schema(request())).unwrap().into_inner();
        assert_eq!(actual, expected);
        let schema = Schema::try_from(&expected).unwrap();
        assert_eq!(schema.fields().len(), fields);
        let mut requests = (0..=ITERATIONS).map(|_| request()).collect::<Vec<_>>().into_iter();
        bench(&format!("describe {fields} scalar fields through Flight"), ITERATIONS, || {
            runtime.block_on(server.get_schema(requests.next().unwrap())).unwrap().into_inner()
        });
        bench(
            &format!("plan {fields} fields and encode their schema with DataFusion"),
            ITERATIONS,
            || direct(&sql),
        );
        bench(&format!("encode a schema of {fields} fields with Arrow"), ITERATIONS, || {
            SchemaResult::try_from(SchemaAsIpc::new(&schema, &IpcWriteOptions::default())).unwrap()
        });
    }
}
