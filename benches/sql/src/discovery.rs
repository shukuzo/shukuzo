//! Complete Flight discovery answers, beside the Arrow Flight encoder over the same batches, read
//! once. The encoder excludes the declaration lookup, result status, admission and tickets. One
//! generated state, warmed declaration set, server, connection and Tokio worker are shared. No
//! storage place varies.
use arrow::record_batch::RecordBatch;
use arrow_flight::FlightDescriptor;
use arrow_flight::sql::{
    Command, CommandGetCatalogs, CommandGetDbSchemas, CommandGetSqlInfo, CommandGetTableTypes,
    CommandGetTables, SqlInfo,
};
use prost::Message as _;
use tonic::Request;

use crate::query::{self, Head};
use crate::small;

const ITERATIONS: u32 = 16;

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let owner = Head::new(store);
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
        let request = || Request::new(descriptor.clone());
        let (schema, batches) = query::read(&owner, request());
        let encoded = || query::encoded(&owner, &schema, batches.clone());
        assert_eq!(query::served(&owner, request()), encoded());
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        let mut requests = (0..=ITERATIONS).map(|_| request()).collect::<Vec<_>>().into_iter();
        shukuzo_test_utils::bench::bench(
            &format!("discover {rows} Flight {name}"),
            ITERATIONS,
            || query::served(&owner, requests.next().unwrap()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("encode {rows} {name} with the Arrow Flight encoder"),
            ITERATIONS,
            encoded,
        );
    }
}
