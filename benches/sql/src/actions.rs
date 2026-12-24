//! Flight action discovery and refusals through public service methods, beside upstream protobuf
//! decoding of the same bytes. Request bodies and transport extensions are prepared outside each
//! count, and the service consumes them. These paths read no relation and have no storage place.
//! Rejected transaction queries are decoded but never parsed as SQL. Varying opaque bodies of
//! unknown actions and malformed protobufs also checks paths that need not read every byte.
use arrow::datatypes::Schema;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    Any, Command, CommandGetCatalogs, CommandStatementQuery, ProstMessageExt as _,
};
use arrow_flight::{Action, Criteria, Empty, FlightDescriptor, Ticket};
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_sql::flight::Server;
use tokio::runtime::Runtime;
use tonic::{Code, Request, Response, Status};

use crate::query::{self, Head};
use crate::small;

const ITERATIONS: u32 = 64;

struct Calls<'owner> {
    server: Server,
    runtime: &'owner Runtime,
}

impl Calls<'_> {
    fn refusal<
        T: Clone,
        R,
        F: Fn(Request<T>) -> Fut,
        Fut: Future<Output = Result<Response<R>, Status>>,
    >(
        &self,
        name: &str,
        body: T,
        operation: F,
        code: Code,
    ) {
        let refused = |request| self.runtime.block_on(operation(request)).err().unwrap();
        assert_eq!(refused(Request::new(body.clone())).code(), code);
        let mut requests = vec![body; ITERATIONS as usize + 1].into_iter().map(Request::new);
        shukuzo_test_utils::bench::bench(&format!("refuse {name}"), ITERATIONS, || {
            refused(requests.next().unwrap())
        });
    }
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let owner = Head::new(store);
    let calls = Calls { server: owner.server(), runtime: &owner.runtime };
    shukuzo_test_utils::bench::bench("list three Flight actions", ITERATIONS, || {
        calls.runtime.block_on(async {
            let actions = calls.server.list_actions(Request::new(Empty {})).await.unwrap();
            actions.into_inner().try_collect::<Vec<_>>().await.unwrap()
        })
    });
    calls.refusal(
        "flight listing",
        Criteria::default(),
        |request| calls.server.list_flights(request),
        Code::Unimplemented,
    );
    calls.refusal(
        "query polling",
        FlightDescriptor::new_cmd(Vec::new()),
        |request| calls.server.poll_flight_info(request),
        Code::Unimplemented,
    );
    calls.refusal(
        "path descriptor",
        FlightDescriptor::new_path(vec!["query".to_owned()]),
        |request| calls.server.get_schema(request),
        Code::InvalidArgument,
    );
    let catalogs = CommandGetCatalogs {}.as_any().encode_to_vec();
    calls.refusal(
        "mismatched prepare command",
        Action::new("CreatePreparedStatement", catalogs.clone()),
        |request| calls.server.do_action(request),
        Code::InvalidArgument,
    );
    calls.refusal(
        "non-ticket command",
        Ticket::new(catalogs),
        |request| calls.server.do_get(request),
        Code::InvalidArgument,
    );
    for bytes in [16, 256, 4096] {
        calls.refusal(
            &format!("unknown action with {bytes} body bytes"),
            Action::new("Unknown", vec![0xAA; bytes]),
            |request| calls.server.do_action(request),
            Code::Unimplemented,
        );
        let malformed = vec![0xFF; bytes];
        calls.refusal(
            &format!("malformed prepare command of {bytes} bytes"),
            Action::new("CreatePreparedStatement", malformed.clone()),
            |request| calls.server.do_action(request),
            Code::InvalidArgument,
        );
        shukuzo_test_utils::bench::bench(
            &format!("decode malformed {bytes}-byte envelope with prost"),
            ITERATIONS,
            || Any::decode(malformed.as_slice()).unwrap_err(),
        );
        let query = format!("SELECT 1{}", " ".repeat(bytes - 8));
        let transaction = CommandStatementQuery { query, transaction_id: Some(vec![1].into()) }
            .as_any()
            .encode_to_vec();
        calls.refusal(
            &format!("transaction query of {bytes} SQL bytes"),
            FlightDescriptor::new_cmd(transaction.clone()),
            |request| calls.server.get_schema(request),
            Code::Unimplemented,
        );
        shukuzo_test_utils::bench::bench(
            &format!("decode a {bytes}-SQL-byte Flight command with prost"),
            ITERATIONS,
            || Command::try_from(Any::decode(transaction.as_slice()).unwrap()).unwrap(),
        );
    }
    // reason: refusal paths must release admission before the next valid request uses it.
    let request = Request::new(query::descriptor("SELECT 1 AS ok"));
    let result = calls.runtime.block_on(calls.server.get_schema(request)).unwrap().into_inner();
    let schema = Schema::try_from(&result).unwrap();
    assert_eq!(schema.fields().len(), 1);
}
