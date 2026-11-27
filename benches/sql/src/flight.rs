//! Complete single-batch scalar answers through Flight's public service, beside the same SQL
//! answer and Arrow Flight encoder directly. Both paths plan and consume the same statement;
//! the direct path holds its one batch before encoding. Set-up shares one generated three-key
//! state, declaration owner, server, connection, fixed clock and one-worker Tokio runtime.
//! No socket is opened, and scalar rows have no storage place.
//! A range supplies the rows without growing the statement beyond its token limit.
use crate::{memory, query, small};

use arrow::ipc::writer::IpcWriteOptions;
use arrow_flight::FlightDescriptor;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use futures::{TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_sql::flight::{Clock, Connection, Server};
use shukuzo_sql::session::Head;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;
use std::time::SystemTime;
use tonic::Request;

const ITERATIONS: u32 = 16;

fn request<T>(value: T, connection: &Arc<Connection>, clock: &Clock) -> Request<T> {
    let mut request = Request::new(value);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    let _ = request.extensions_mut().insert(clock.clone());
    request
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Arc::new(Head::new(store));
    let server = Server::new(Arc::clone(&owner), memory::QUERY_BYTES, 2, None);
    let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
    let clock = Clock::new(|| SystemTime::UNIX_EPOCH);
    let runtime = query::runtime();
    let served = |sql: &str| {
        runtime.block_on(async {
            let descriptor = FlightDescriptor::new_cmd(
                CommandStatementQuery { query: sql.into(), transaction_id: None }
                    .as_any()
                    .encode_to_vec(),
            );
            let info = server
                .get_flight_info(request(descriptor, &connection, &clock))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(info.endpoint.len(), 1);
            let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
            server
                .do_get(request(ticket, &connection, &clock))
                .await
                .unwrap()
                .into_inner()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
    };
    let direct = |sql: &str| {
        let (schema, batches) = query::batches(&runtime, &owner, &head, sql);
        assert_eq!(batches.len(), 1);
        runtime
            .block_on(
                FlightDataEncoderBuilder::new()
                    .with_schema(schema)
                    .with_options(IpcWriteOptions::default())
                    .with_dictionary_handling(DictionaryHandling::Resend)
                    .build(stream::iter(batches.into_iter().map(Ok)))
                    .try_collect::<Vec<_>>(),
            )
            .unwrap()
    };
    for rows in [1, 16, 256] {
        let sql = format!("SELECT value FROM range(0, {rows})");
        assert_eq!(served(&sql), direct(&sql));
        bench(&format!("answer {rows} scalar rows through Flight"), ITERATIONS, || served(&sql));
        bench(
            &format!("serve {rows} scalar rows with the Arrow Flight encoder"),
            ITERATIONS,
            || direct(&sql),
        );
    }
}
