//! Flight action discovery and refusals through public service methods, beside direct message
//! construction, upstream protobuf decoding and Tonic status construction. Request bodies and
//! transport extensions are prepared outside each count; the service consumes those requests,
//! while codec references borrow the identical bytes. One connection, server and Tokio worker
//! are shared, with metrics disabled. These paths read no relation and have no storage place.
//! Rejected transaction queries are decoded but never parsed as SQL. Varying opaque bodies of
//! unknown actions and malformed protobufs also checks paths that need not read every byte.
use std::sync::Arc;

use arrow::datatypes::Schema;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, Any, Command, CommandGetCatalogs, CommandStatementQuery,
    ProstMessageExt as _,
};
use arrow_flight::{Action, ActionType, Criteria, Empty, FlightDescriptor, Ticket};
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_sql::flight::{Connection, Server};
use shukuzo_sql::session::Head;
use tonic::{Code, Request, Response, Status};

use crate::{memory, query, small};

const ITERATIONS: u32 = 64;

struct Calls {
    server: Server,
    connection: Arc<Connection>,
    runtime: tokio::runtime::Runtime,
}

fn decoded(bytes: &[u8]) -> Command {
    Command::try_from(Any::decode(bytes).unwrap()).unwrap()
}

fn same(actual: &Status, expected: &Status) {
    assert_eq!(actual.code(), expected.code());
    assert_eq!(actual.message(), expected.message());
    assert_eq!(actual.details(), expected.details());
    assert!(actual.metadata().is_empty());
    assert!(expected.metadata().is_empty());
}

impl Calls {
    fn request<T>(&self, body: T) -> Request<T> {
        let mut request = Request::new(body);
        let _ = request.extensions_mut().insert(Arc::clone(&self.connection));
        request
    }

    fn refusal<
        T: Clone,
        R,
        F: Fn(Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
        G: Fn() -> Status,
    >(
        &self,
        name: &str,
        body: T,
        operation: F,
        code: Code,
        floor: G,
    ) {
        let expected = floor();
        assert_eq!(expected.code(), code);
        let actual = self.runtime.block_on(operation(self.request(body.clone()))).err().unwrap();
        same(&actual, &expected);
        let mut requests =
            (0..=ITERATIONS).map(|_| self.request(body.clone())).collect::<Vec<_>>().into_iter();
        shukuzo_test_utils::bench::bench(&format!("refuse Flight {name}"), ITERATIONS, || {
            self.runtime.block_on(operation(requests.next().unwrap())).err().unwrap()
        });
        shukuzo_test_utils::bench::bench(
            &format!("construct {name} refusal with Tonic and its codec"),
            ITERATIONS,
            || self.runtime.block_on(async { floor() }),
        );
        assert!(requests.next().is_none());
    }
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let runtime = query::runtime();
    let calls = Calls {
        server: Server::new(
            Arc::new(Head::new(store)),
            memory::QUERY_BYTES,
            1 << 30,
            None,
            runtime.handle().clone(),
        ),
        connection: Arc::new(Connection::new(memory::QUERY_BYTES)),
        runtime,
    };
    let listed = |request| {
        calls.runtime.block_on(async {
            calls
                .server
                .list_actions(request)
                .await
                .unwrap()
                .into_inner()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
    };
    let actions = listed(calls.request(Empty {}));
    assert_eq!(
        // plainstyle-allow(raw-identifier): `r#type` is the field name of the upstream `ActionType` message.
        actions.iter().map(|action| action.r#type.as_str()).collect::<Vec<_>>(),
        ["CreatePreparedStatement", "ClosePreparedStatement", "CancelFlightInfo"],
    );
    assert!(actions.iter().all(|action| !action.description.is_empty()));
    let direct = || {
        calls.runtime.block_on(async {
            futures::stream::iter(actions.iter().cloned().map(Ok::<ActionType, Status>))
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
    };
    assert_eq!(actions, direct());
    let mut requests =
        (0..=ITERATIONS).map(|_| calls.request(Empty {})).collect::<Vec<_>>().into_iter();
    shukuzo_test_utils::bench::bench("list three Flight actions", ITERATIONS, || {
        listed(requests.next().unwrap())
    });
    shukuzo_test_utils::bench::bench(
        "construct and collect three Flight action messages",
        ITERATIONS,
        direct,
    );
    assert!(requests.next().is_none());

    calls.refusal(
        "flight listing",
        Criteria::default(),
        |request| calls.server.list_flights(request),
        Code::Unimplemented,
        || Status::unimplemented("This node does not implement ListFlights."),
    );
    calls.refusal(
        "query polling",
        FlightDescriptor::new_cmd(Vec::new()),
        |request| calls.server.poll_flight_info(request),
        Code::Unimplemented,
        || Status::unimplemented("This node does not implement PollFlightInfo."),
    );
    calls.refusal(
        "path descriptor",
        FlightDescriptor::new_path(vec!["query".to_owned()]),
        |request| calls.server.get_schema(request),
        Code::InvalidArgument,
        || Status::invalid_argument("Flight SQL requires a command descriptor"),
    );
    let catalogs = CommandGetCatalogs {}.as_any().encode_to_vec();
    assert!(matches!(decoded(&catalogs), Command::CommandGetCatalogs(_)));
    calls.refusal(
        "mismatched prepare command",
        Action::new("CreatePreparedStatement", catalogs.clone()),
        |request| calls.server.do_action(request),
        Code::InvalidArgument,
        || {
            let command = decoded(&catalogs);
            assert!(matches!(command, Command::CommandGetCatalogs(_)));
            Status::invalid_argument("expected CreatePreparedStatement request")
        },
    );
    calls.refusal(
        "non-ticket command",
        Ticket::new(catalogs.clone()),
        |request| calls.server.do_get(request),
        Code::InvalidArgument,
        || {
            let command = decoded(&catalogs);
            assert!(matches!(command, Command::CommandGetCatalogs(_)));
            Status::invalid_argument("expected a result ticket")
        },
    );
    for bytes in [16, 256, 4096] {
        calls.refusal(
            &format!("unknown action with {bytes} body bytes"),
            Action::new("Unknown", vec![0xAA; bytes]),
            |request| calls.server.do_action(request),
            Code::Unimplemented,
            || Status::unimplemented("unsupported Flight action"),
        );
        let malformed = vec![0xFF; bytes];
        calls.refusal(
            &format!("malformed prepare command of {bytes} bytes"),
            Action::new("CreatePreparedStatement", malformed.clone()),
            |request| calls.server.do_action(request),
            Code::InvalidArgument,
            || Status::invalid_argument(Any::decode(malformed.as_slice()).unwrap_err().to_string()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("decode malformed {bytes}-byte envelope with prost"),
            ITERATIONS,
            || Any::decode(malformed.as_slice()).unwrap_err(),
        );
        let query = format!("SELECT 1{}", " ".repeat(bytes - 8));
        assert_eq!(query.len(), bytes);
        let transaction =
            CommandStatementQuery { query: query.clone(), transaction_id: Some(vec![1].into()) }
                .as_any()
                .encode_to_vec();
        let Command::CommandStatementQuery(statement) = decoded(&transaction) else {
            panic!("a statement query command");
        };
        assert_eq!(statement.query, query);
        assert_eq!(statement.transaction_id.as_deref(), Some([1].as_slice()));
        calls.refusal(
            &format!("transaction query of {bytes} SQL bytes"),
            FlightDescriptor::new_cmd(transaction.clone()),
            |request| calls.server.get_schema(request),
            Code::Unimplemented,
            || {
                let Command::CommandStatementQuery(statement) = decoded(&transaction) else {
                    panic!("a statement query command");
                };
                assert!(statement.transaction_id.is_some());
                Status::unimplemented("the node's tables are read-only; there are no transactions.")
            },
        );
        shukuzo_test_utils::bench::bench(
            &format!("decode a {bytes}-SQL-byte Flight command with prost"),
            ITERATIONS,
            || decoded(&transaction),
        );
    }
    for bytes in [0, 7, 9] {
        let command = ActionClosePreparedStatementRequest {
            prepared_statement_handle: vec![0; bytes].into(),
        }
        .as_any()
        .encode_to_vec();
        calls.refusal(
            &format!("prepared handle of {bytes} bytes"),
            Action::new("ClosePreparedStatement", command.clone()),
            |request| calls.server.do_action(request),
            Code::InvalidArgument,
            || {
                let Command::ActionClosePreparedStatementRequest(statement) = decoded(&command)
                else {
                    panic!("a prepared statement close command");
                };
                let handle: Result<[u8; 8], _> =
                    statement.prepared_statement_handle.as_ref().try_into();
                let _ = handle.unwrap_err();
                Status::invalid_argument("Flight handle must contain eight bytes")
            },
        );
    }
    // reason: refusal paths must release admission before the next valid request uses it.
    let request = calls.request(FlightDescriptor::new_cmd(
        CommandStatementQuery { query: "SELECT 1 AS ok".to_owned(), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    ));
    let result = calls.runtime.block_on(calls.server.get_schema(request)).unwrap().into_inner();
    let schema = Schema::try_from(&result).unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "ok");
}
