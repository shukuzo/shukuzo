//! Complete Flight discovery answers beside Arrow Flight SQL builders and IPC encoding.
//! Declarations are read once through `information_schema` and per-table schema requests before
//! counting; both paths use those same names and fields. The direct path excludes declaration
//! lookup, result status, admission and tickets. One generated state, warmed declaration set,
//! server, connection, fixed clock and Tokio worker are shared. No storage place varies.
use crate::{memory, query, small};

use arrow::datatypes::{Schema, SchemaRef};
use arrow::ipc::writer::IpcWriteOptions;
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::metadata::SqlInfoDataBuilder;
use arrow_flight::sql::{
    Any, Command, CommandGetCatalogs, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes,
    CommandGetTables, CommandStatementQuery, ProstMessageExt as _, SqlInfo,
    SqlSupportedTransaction,
};
use arrow_flight::{FlightData, FlightDescriptor};
use futures::{TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_sql::flight::{Clock, Connection, Server};
use shukuzo_sql::session::Head;
use shukuzo_test_utils::bench::bench;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;
use tonic::Request;

const ITERATIONS: u32 = 16;

type Declarations = BTreeMap<String, BTreeMap<String, SchemaRef>>;

fn request<T>(value: T, connection: &Arc<Connection>, clock: &Clock) -> Request<T> {
    let mut request = Request::new(value);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    let _ = request.extensions_mut().insert(clock.clone());
    request
}

#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
fn build(descriptor: FlightDescriptor, catalog: &str, declarations: &Declarations) -> RecordBatch {
    match Command::try_from(Any::decode(descriptor.cmd.as_ref()).unwrap()).unwrap() {
        Command::CommandGetCatalogs(command) => {
            let mut builder = command.into_builder();
            builder.append(catalog);
            builder.build().unwrap()
        }
        Command::CommandGetDbSchemas(command) => {
            let mut builder = command.into_builder();
            for name in declarations.keys() {
                builder.append(catalog, name);
            }
            builder.build().unwrap()
        }
        Command::CommandGetTables(command) => {
            let mut builder = command.into_builder();
            for (schema, tables) in declarations {
                for (name, fields) in tables {
                    builder.append(catalog, schema, name, "VIEW", fields).unwrap();
                }
            }
            builder.build().unwrap()
        }
        Command::CommandGetTableTypes(command) => {
            let mut builder = command.into_builder();
            builder.append("VIEW");
            builder.build().unwrap()
        }
        Command::CommandGetSqlInfo(command) => {
            let mut builder = SqlInfoDataBuilder::new();
            builder.append(SqlInfo::FlightSqlServerName, "Shukuzo");
            builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
            builder.append(SqlInfo::FlightSqlServerArrowVersion, arrow::ARROW_VERSION);
            builder.append(SqlInfo::FlightSqlServerReadOnly, true);
            builder.append(SqlInfo::FlightSqlServerSql, true);
            builder.append(SqlInfo::FlightSqlServerSubstrait, false);
            builder
                .append(SqlInfo::FlightSqlServerTransaction, SqlSupportedTransaction::None as i32);
            builder.append(SqlInfo::FlightSqlServerBulkIngestion, false);
            let data = builder.build().unwrap();
            command.into_builder(&data).build().unwrap()
        }
        _ => panic!("a discovery command"),
    }
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Arc::new(Head::new(store));
    let server = Server::new(Arc::clone(&owner), memory::QUERY_BYTES, 2, None);
    let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
    let clock = Clock::new(|| SystemTime::UNIX_EPOCH);
    let runtime = query::runtime();
    let names = query::answer(
        &runtime,
        &owner,
        &head,
        "SELECT table_catalog, table_schema, table_name FROM information_schema.tables \
         WHERE table_schema <> 'information_schema' ORDER BY 1, 2, 3",
    );
    let mut catalog = None;
    let mut declarations = Declarations::new();
    for batch in names {
        for row in 0..batch.num_rows() {
            let name = array_value_to_string(batch.column(0), row).unwrap();
            assert_eq!(catalog.get_or_insert(name.clone()).as_str(), name.as_str());
            let schema = array_value_to_string(batch.column(1), row).unwrap();
            let table = array_value_to_string(batch.column(2), row).unwrap();
            let descriptor = FlightDescriptor::new_cmd(
                CommandStatementQuery {
                    query: format!(
                        "SELECT * FROM \"{}\".\"{}\" LIMIT 0",
                        schema.replace('"', "\"\""),
                        table.replace('"', "\"\"")
                    ),
                    transaction_id: None,
                }
                .as_any()
                .encode_to_vec(),
            );
            let response = runtime
                .block_on(server.get_schema(request(descriptor, &connection, &clock)))
                .unwrap()
                .into_inner();
            let fields = Arc::new(Schema::try_from(&response).unwrap());
            let _ = declarations.entry(schema).or_default().insert(table, fields);
        }
    }
    let catalog = catalog.unwrap();
    assert!(!declarations.is_empty());
    let served = |descriptor| {
        runtime.block_on(async {
            let info = server.get_flight_info(descriptor).await.unwrap().into_inner();
            assert!(!info.app_metadata.is_empty());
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
    let direct = |descriptor| {
        let batch = build(descriptor, &catalog, &declarations);
        runtime
            .block_on(
                FlightDataEncoderBuilder::new()
                    .with_schema(batch.schema())
                    .with_options(IpcWriteOptions::default())
                    .with_dictionary_handling(DictionaryHandling::Resend)
                    .build(stream::iter([Ok(batch)]))
                    .try_collect::<Vec<_>>(),
            )
            .unwrap()
    };
    let mut commands = vec![
        ("catalogs", Command::CommandGetCatalogs(CommandGetCatalogs {})),
        (
            "schemas",
            Command::CommandGetDbSchemas(CommandGetDbSchemas {
                catalog: None,
                db_schema_filter_pattern: None,
            }),
        ),
        ("table types", Command::CommandGetTableTypes(CommandGetTableTypes {})),
    ];
    for include_schema in [false, true] {
        for pattern in [Some("chains".to_owned()), None] {
            commands.push((
                if include_schema { "table schemas" } else { "tables" },
                Command::CommandGetTables(CommandGetTables {
                    catalog: None,
                    db_schema_filter_pattern: None,
                    table_name_filter_pattern: pattern,
                    table_types: Vec::new(),
                    include_schema,
                }),
            ));
        }
    }
    for info in [vec![SqlInfo::FlightSqlServerName as u32], Vec::new()] {
        commands.push(("SQL capabilities", Command::CommandGetSqlInfo(CommandGetSqlInfo { info })));
    }
    for (name, command) in commands {
        let descriptor = FlightDescriptor::new_cmd(command.into_any().encode_to_vec());
        let expected = build(descriptor.clone(), &catalog, &declarations);
        let decode = |messages: Vec<FlightData>| {
            runtime
                .block_on(
                    FlightRecordBatchStream::new_from_flight_data(stream::iter(
                        messages.into_iter().map(Ok),
                    ))
                    .try_collect::<Vec<_>>(),
                )
                .unwrap()
        };
        for messages in
            [served(request(descriptor.clone(), &connection, &clock)), direct(descriptor.clone())]
        {
            let batches = decode(messages);
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].schema().fields(), expected.schema().fields());
            assert_eq!(batches[0].num_rows(), expected.num_rows());
            assert_eq!(batches[0].columns(), expected.columns());
        }
        let rows = expected.num_rows();
        let mut requests = (0..=ITERATIONS)
            .map(|_| request(descriptor.clone(), &connection, &clock))
            .collect::<Vec<_>>()
            .into_iter();
        bench(&format!("discover {rows} Flight {name}"), ITERATIONS, || {
            served(requests.next().unwrap())
        });
        let mut descriptors =
            (0..=ITERATIONS).map(|_| descriptor.clone()).collect::<Vec<_>>().into_iter();
        bench(&format!("build and encode {rows} {name} with Arrow"), ITERATIONS, || {
            direct(descriptors.next().unwrap())
        });
    }
}
