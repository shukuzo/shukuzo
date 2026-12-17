//! Prepared-statement creation and closing beside protobuf, a charged `BTreeMap` and handle
//! serialization directly. Creation starts with empty maps; closing starts with one statement.
//! The direct reservation charges the SQL allocation; Flight's fixed bookkeeping allowance is
//! its own overhead. Seventeen connections, maps, pools and requests are prepared per operation
//! outside measurement. Set-up shares one generated state, server and Tokio runtime. SQL byte
//! length varies independently of statement count; these handles have no storage place.
use core::sync::atomic::{AtomicU64, Ordering};
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_flight::Action;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{
    ActionClosePreparedStatementRequest, ActionCreatePreparedStatementRequest,
    ActionCreatePreparedStatementResult, Any, Command, ProstMessageExt as _,
};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures::TryStreamExt as _;
use parking_lot::Mutex;
use prost::Message as _;
use shukuzo_sql::flight::{Connection, Server};
use shukuzo_sql::session::Head;
use tonic::Request;

use crate::{memory, query, small};

const ITERATIONS: u32 = 16;

type Statements = Mutex<
    BTreeMap<
        u64,
        (
            String,
            Vec<datafusion::common::metadata::ScalarAndMetadata>,
            MemoryReservation,
            MemoryReservation,
        ),
    >,
>;

fn request(action: Action, connection: &Arc<Connection>) -> Request<Action> {
    let mut request = Request::new(action);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    request
}

fn insert(
    action: Action,
    statements: &Statements,
    pool: &Arc<dyn MemoryPool>,
    sequence: &AtomicU64,
) -> Vec<arrow_flight::Result> {
    let command = Command::try_from(Any::decode(action.body).unwrap()).unwrap();
    let Command::ActionCreatePreparedStatementRequest(statement) = command else {
        panic!("prepared statement creation command");
    };
    assert!(statement.transaction_id.is_none());
    let sql = statement.query;
    let memory = MemoryConsumer::new("prepared SQL").register(pool);
    memory.try_grow(sql.capacity()).unwrap();
    let parameters_memory = memory.new_empty();
    let id = sequence.fetch_add(1, Ordering::Relaxed);
    let _ = statements.lock().insert(id, (sql, Vec::new(), memory, parameters_memory));
    let result = ActionCreatePreparedStatementResult {
        prepared_statement_handle: id.to_be_bytes().to_vec().into(),
        dataset_schema: Default::default(),
        parameter_schema: Default::default(),
    };
    vec![arrow_flight::Result::new(result.as_any().encode_to_vec())]
}

fn remove(action: Action, statements: &Statements) -> Vec<arrow_flight::Result> {
    let command = Command::try_from(Any::decode(action.body).unwrap()).unwrap();
    let Command::ActionClosePreparedStatementRequest(statement) = command else {
        panic!("prepared statement closing command");
    };
    let id = u64::from_be_bytes(statement.prepared_statement_handle.as_ref().try_into().unwrap());
    let mut statements = statements.lock();
    let statement = statements.remove(&id).unwrap();
    *statements = BTreeMap::new();
    drop(statement);
    Vec::new()
}

fn close_action(response: &[arrow_flight::Result]) -> Action {
    assert_eq!(response.len(), 1);
    let result = Any::decode(response[0].body.clone())
        .unwrap()
        .unpack::<ActionCreatePreparedStatementResult>()
        .unwrap()
        .unwrap();
    assert_eq!(result.prepared_statement_handle.len(), 8);
    Action::new(
        "ClosePreparedStatement",
        ActionClosePreparedStatementRequest {
            prepared_statement_handle: result.prepared_statement_handle,
        }
        .as_any()
        .encode_to_vec(),
    )
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let runtime = query::runtime();
    let server = Server::new(
        Arc::new(Head::new(store)),
        memory::QUERY_BYTES,
        1 << 30,
        None,
        runtime.handle().clone(),
    );
    let sequence = AtomicU64::new(0);
    let served = |request| {
        runtime.block_on(async {
            server
                .do_action(request)
                .await
                .unwrap()
                .into_inner()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
    };
    for bytes in [16, 256, 4096] {
        let sql = format!("SELECT 1{}", " ".repeat(bytes - 8));
        assert_eq!(sql.len(), bytes);
        let action = Action::new(
            "CreatePreparedStatement",
            ActionCreatePreparedStatementRequest { query: sql, transaction_id: None }
                .as_any()
                .encode_to_vec(),
        );
        let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
        let statements = Statements::default();
        let pool = memory::pool();
        let actual = served(request(action.clone(), &connection));
        let expected = insert(action.clone(), &statements, &pool, &sequence);
        assert_eq!(actual, expected);
        let close = close_action(&actual);
        assert_eq!(served(request(close.clone(), &connection)), remove(close.clone(), &statements));
        assert_eq!(pool.reserved(), 0);
        let Err(error) = runtime.block_on(server.do_action(request(close, &connection))) else {
            panic!("a closed statement has no handle");
        };
        assert_eq!(error.code(), tonic::Code::NotFound);

        let connections = (0..=ITERATIONS)
            .map(|_| Arc::new(Connection::new(memory::QUERY_BYTES)))
            .collect::<Vec<_>>();
        let mut requests = connections
            .iter()
            .map(|connection| request(action.clone(), connection))
            .collect::<Vec<_>>()
            .into_iter();
        shukuzo_test_utils::bench::bench(
            &format!("prepare {bytes} SQL bytes through Flight"),
            ITERATIONS,
            || served(requests.next().unwrap()),
        );
        let maps = (0..=ITERATIONS).map(|_| Statements::default()).collect::<Vec<_>>();
        let pools = (0..=ITERATIONS).map(|_| memory::pool()).collect::<Vec<_>>();
        let mut inputs = maps
            .iter()
            .zip(&pools)
            .zip((0..=ITERATIONS).map(|_| action.clone()).collect::<Vec<_>>());
        shukuzo_test_utils::bench::bench(
            &format!("insert {bytes} SQL bytes in a charged map"),
            ITERATIONS,
            || {
                let ((map, pool), action) = inputs.next().unwrap();
                insert(action, map, pool, &sequence)
            },
        );
        drop(inputs);
        drop(connections);
        drop(maps);
        for pool in &pools {
            assert_eq!(pool.reserved(), 0);
        }

        let connections = (0..=ITERATIONS)
            .map(|_| Arc::new(Connection::new(memory::QUERY_BYTES)))
            .collect::<Vec<_>>();
        let mut requests = connections
            .iter()
            .map(|connection| {
                let response = served(request(action.clone(), connection));
                request(close_action(&response), connection)
            })
            .collect::<Vec<_>>()
            .into_iter();
        let maps = (0..=ITERATIONS).map(|_| Statements::default()).collect::<Vec<_>>();
        let pools = (0..=ITERATIONS).map(|_| memory::pool()).collect::<Vec<_>>();
        let mut inputs = maps
            .iter()
            .zip(&pools)
            .map(|(map, pool)| {
                let response = insert(action.clone(), map, pool, &sequence);
                (map, close_action(&response))
            })
            .collect::<Vec<_>>()
            .into_iter();
        shukuzo_test_utils::bench::bench(
            &format!("close a Flight statement of {bytes} SQL bytes"),
            ITERATIONS,
            || served(requests.next().unwrap()),
        );
        shukuzo_test_utils::bench::bench(
            &format!("remove {bytes} SQL bytes from a charged map"),
            ITERATIONS,
            || {
                let (map, action) = inputs.next().unwrap();
                remove(action, map)
            },
        );
        for (map, pool) in maps.iter().zip(&pools) {
            assert!(map.lock().is_empty());
            assert_eq!(pool.reserved(), 0);
        }
    }
}
