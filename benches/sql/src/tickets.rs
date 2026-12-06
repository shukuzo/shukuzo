//! Unused-ticket deadlines, expiry, cancellation and connection drop at the public limit of
//! two tickets per connection. Each ticket holds one distinct single-row scalar statement.
//! Direct maps hold public `Session::execute` readers for the identical SQL, an unused-ticket
//! permit and the advertised deadline. Those readers wrap the private SQL streams; Flight's
//! additional serving/admission ownership is outside this component reference. Handle bytes
//! remain opaque map keys.
//! Each destructive call gets its own server, connection and direct map prepared outside the
//! count. One declaration head and Tokio worker are shared. Scalar results have no placement.
use core::time::Duration;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::SystemTime;

use arrow::array::{ArrayRef, Int64Array};
use arrow::compute::concat_batches;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{Any, Command, CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{
    Action, CancelFlightInfoRequest, CancelFlightInfoResult, CancelStatus, FlightData,
    FlightDescriptor, FlightInfo, Ticket,
};
use futures::TryStreamExt as _;
use parking_lot::Mutex;
use prost::Message as _;
use shukuzo_sql::flight::{
    CONNECTION_QUERIES, Clock, Connection, MAX_TICKETS, Server, TICKET_EXPIRATION,
};
use shukuzo_sql::session::Head;
use shukuzo_store::finality::Finalized;
use shukuzo_test_utils::bench::bench;
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tonic::Request;

use crate::query::Reader;
use crate::{memory, query, small};

const ITERATIONS: u32 = 16;

type Queries = Mutex<BTreeMap<Vec<u8>, (Reader, OwnedSemaphorePermit, SystemTime)>>;

struct Pair {
    server: Server,
    connection: Option<Arc<Connection>>,
    direct: Option<Queries>,
    infos: Vec<FlightInfo>,
    notify: Arc<Notify>,
    _permits: Arc<Semaphore>,
}

fn request<T>(body: T, connection: &Arc<Connection>, now: SystemTime) -> Request<T> {
    let mut request = Request::new(body);
    let _ = request.extensions_mut().insert(Arc::clone(connection));
    let _ = request.extensions_mut().insert(Clock::new(move || now));
    request
}

fn descriptor(value: usize) -> FlightDescriptor {
    FlightDescriptor::new_cmd(
        CommandStatementQuery { query: format!("SELECT {value} AS value"), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    )
}

fn handle(ticket: Ticket) -> Vec<u8> {
    let command = Command::try_from(Any::decode(ticket.ticket).unwrap()).unwrap();
    let Command::TicketStatementQuery(ticket) = command else {
        panic!("an advertised result ticket");
    };
    ticket.statement_handle.to_vec()
}

fn build(
    count: usize,
    owner: &Arc<Head>,
    head: &Finalized,
    runtime: &tokio::runtime::Runtime,
) -> Pair {
    assert!(count <= CONNECTION_QUERIES);
    let server = Server::new(Arc::clone(owner), memory::QUERY_BYTES, CONNECTION_QUERIES, None);
    let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
    let permits = Arc::new(Semaphore::new(MAX_TICKETS));
    let mut direct = BTreeMap::new();
    let mut infos = Vec::new();
    for index in 0..count {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(u64::try_from(index).unwrap());
        let info = runtime
            .block_on(server.get_flight_info(request(descriptor(index), &connection, now)))
            .unwrap()
            .into_inner();
        assert_eq!(info.endpoint.len(), 1);
        let endpoint = &info.endpoint[0];
        let expires = now + TICKET_EXPIRATION;
        assert_eq!(endpoint.expiration_time, Some(prost_types::Timestamp::from(expires)));
        let key = handle(endpoint.ticket.clone().unwrap());
        let reader = query::plan(runtime, owner, head, &format!("SELECT {index} AS value"));
        let _ = direct
            .insert(key, (reader, Arc::clone(&permits).try_acquire_owned().unwrap(), expires));
        infos.push(info);
    }
    let pair = Pair {
        server,
        connection: Some(connection),
        direct: Some(Mutex::new(direct)),
        infos,
        notify: Arc::new(Notify::new()),
        _permits: permits,
    };
    pair.check();
    pair
}

impl Pair {
    fn deadline(&self) -> (Option<SystemTime>, Arc<Notify>) {
        (
            self.direct.as_ref().unwrap().lock().values().map(|row| row.2).min(),
            Arc::clone(&self.notify),
        )
    }

    fn check(&self) {
        assert_eq!(self.connection.as_ref().unwrap().deadline().0, self.deadline().0,);
        assert_eq!(Arc::strong_count(self.connection.as_ref().unwrap()), 1);
    }

    fn cancellation(&self, count: usize) -> Action {
        assert!(count > 0 && count <= self.infos.len());
        let mut info = self.infos[0].clone();
        info.endpoint = self.infos[..count].iter().map(|info| info.endpoint[0].clone()).collect();
        Action::new(
            "CancelFlightInfo",
            CancelFlightInfoRequest { info: Some(info) }.encode_to_vec(),
        )
    }

    fn cancel_direct(&self, action: Action) -> Vec<arrow_flight::Result> {
        let info = CancelFlightInfoRequest::decode(action.body).unwrap().info.unwrap();
        let keys = info
            .endpoint
            .into_iter()
            .map(|endpoint| handle(endpoint.ticket.unwrap()))
            .collect::<Vec<_>>();
        let mut queries = self.direct.as_ref().unwrap().lock();
        for key in keys {
            drop(queries.remove(&key).unwrap());
        }
        vec![arrow_flight::Result::new(
            CancelFlightInfoResult::new(CancelStatus::Cancelled).encode_to_vec(),
        )]
    }

    fn recover(&self, runtime: &tokio::runtime::Runtime) {
        if let Some(connection) = &self.connection {
            connection.expire(SystemTime::UNIX_EPOCH + TICKET_EXPIRATION + Duration::from_secs(2));
            assert_eq!(connection.deadline().0, None);
        }
        let connection = Arc::new(Connection::new(memory::QUERY_BYTES));
        let now = SystemTime::UNIX_EPOCH;
        let info = runtime
            .block_on(self.server.get_flight_info(request(descriptor(7), &connection, now)))
            .unwrap()
            .into_inner();
        assert_eq!(info.endpoint.len(), 1);
        connection.expire(now + TICKET_EXPIRATION);
        assert_eq!(connection.deadline().0, None);
    }
}

pub(crate) fn run() {
    let (_directory, store) = small::store();
    let head = store.finalized(None).unwrap().unwrap();
    let owner = Arc::new(query::head(store));
    let runtime = query::runtime();
    let _entered = runtime.enter();
    // The public reader and redeemed Flight stream must answer the same independently known rows.
    {
        let pair = build(CONNECTION_QUERIES, &owner, &head, &runtime);
        for (index, info) in pair.infos.iter().enumerate() {
            let ticket = info.endpoint[0].ticket.clone().unwrap();
            let key = handle(ticket.clone());
            let (reader, _permit, _) = pair.direct.as_ref().unwrap().lock().remove(&key).unwrap();
            let schema = reader.schema();
            let batches = query::drain(reader);
            let expected = concat_batches(&schema, &batches).unwrap();
            let messages: Vec<FlightData> = runtime.block_on(async {
                pair.server
                    .do_get(request(
                        ticket,
                        pair.connection.as_ref().unwrap(),
                        SystemTime::UNIX_EPOCH,
                    ))
                    .await
                    .unwrap()
                    .into_inner()
                    .try_collect()
                    .await
                    .unwrap()
            });
            let batches = runtime
                .block_on(
                    FlightRecordBatchStream::new_from_flight_data(futures::stream::iter(
                        messages.into_iter().map(Ok),
                    ))
                    .try_collect::<Vec<_>>(),
                )
                .unwrap();
            let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
            assert_eq!(actual.columns(), expected.columns());
            assert_eq!(actual.num_rows(), 1);
            assert_eq!(actual.num_columns(), 1);
            let reference: ArrayRef =
                Arc::new(Int64Array::from(vec![i64::try_from(index).unwrap()]));
            assert_eq!(actual.column(0).as_ref(), reference.as_ref());
        }
        pair.check();
        pair.recover(&runtime);
    }
    for count in 0..=CONNECTION_QUERIES {
        {
            let pair = build(count, &owner, &head, &runtime);
            bench(&format!("find the deadline of {count} Flight tickets"), ITERATIONS, || {
                pair.connection.as_ref().unwrap().deadline()
            });
            bench(
                &format!("find the deadline of {count} opaque reader handles"),
                ITERATIONS,
                || pair.deadline(),
            );
            pair.check();
        }
        for (name, now) in [
            ("none", SystemTime::UNIX_EPOCH + TICKET_EXPIRATION - Duration::from_secs(1)),
            ("first", SystemTime::UNIX_EPOCH + TICKET_EXPIRATION),
            ("all", SystemTime::UNIX_EPOCH + TICKET_EXPIRATION + Duration::from_secs(2)),
        ] {
            if (count == 0 && name != "none") || (count == 1 && name == "first") {
                continue;
            }
            let pairs =
                (0..=ITERATIONS).map(|_| build(count, &owner, &head, &runtime)).collect::<Vec<_>>();
            let mut index = 0;
            bench(&format!("expire {name} of {count} Flight tickets"), ITERATIONS, || {
                pairs[index].connection.as_ref().unwrap().expire(now);
                index += 1;
            });
            assert_eq!(index, pairs.len());
            let mut index = 0;
            bench(
                &format!("retain {name}-expired readers from {count} opaque handles"),
                ITERATIONS,
                || {
                    pairs[index].direct.as_ref().unwrap().lock().retain(|_, row| now < row.2);
                    index += 1;
                },
            );
            assert_eq!(index, pairs.len());
            for pair in &pairs {
                pair.check();
                let left = pair.direct.as_ref().unwrap().lock().len();
                assert_eq!(
                    left,
                    match name {
                        "none" => count,
                        "first" => count - 1,
                        "all" => 0,
                        _ => panic!("an expiry selection"),
                    }
                );
                pair.recover(&runtime);
            }
        }
        for selected in 1..=count {
            let pairs =
                (0..=ITERATIONS).map(|_| build(count, &owner, &head, &runtime)).collect::<Vec<_>>();
            let actions = pairs.iter().map(|pair| pair.cancellation(selected)).collect::<Vec<_>>();
            let mut requests = pairs
                .iter()
                .zip(&actions)
                .map(|(pair, action)| {
                    request(
                        action.clone(),
                        pair.connection.as_ref().unwrap(),
                        SystemTime::UNIX_EPOCH,
                    )
                })
                .collect::<Vec<_>>()
                .into_iter();
            let mut actual = Vec::with_capacity(pairs.len());
            bench(&format!("cancel {selected} of {count} Flight tickets"), ITERATIONS, || {
                let reply = runtime.block_on(async {
                    pairs[actual.len()]
                        .server
                        .do_action(requests.next().unwrap())
                        .await
                        .unwrap()
                        .into_inner()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap()
                });
                actual.push(reply);
            });
            assert!(requests.next().is_none());
            let mut actions = actions.into_iter();
            let mut expected = Vec::with_capacity(pairs.len());
            bench(
                &format!("cancel {selected} of {count} opaque reader handles"),
                ITERATIONS,
                || {
                    expected.push(runtime.block_on(async {
                        pairs[expected.len()].cancel_direct(actions.next().unwrap())
                    }));
                },
            );
            assert!(actions.next().is_none());
            assert_eq!(actual, expected);
            for reply in actual {
                assert_eq!(reply.len(), 1);
                let result = CancelFlightInfoResult::decode(reply[0].body.clone()).unwrap();
                assert_eq!(result.status, CancelStatus::Cancelled as i32);
            }
            for pair in &pairs {
                pair.check();
                assert_eq!(pair.direct.as_ref().unwrap().lock().len(), count - selected);
                pair.recover(&runtime);
            }
        }
        let mut pairs =
            (0..=ITERATIONS).map(|_| build(count, &owner, &head, &runtime)).collect::<Vec<_>>();
        let mut index = 0;
        bench(&format!("drop a Flight connection holding {count} tickets"), ITERATIONS, || {
            drop(pairs[index].connection.take().unwrap());
            index += 1;
        });
        assert_eq!(index, pairs.len());
        let mut index = 0;
        bench(&format!("drop a map holding {count} public SQL readers"), ITERATIONS, || {
            drop(pairs[index].direct.take().unwrap());
            index += 1;
        });
        assert_eq!(index, pairs.len());
        for pair in &pairs {
            pair.recover(&runtime);
        }
    }
}
