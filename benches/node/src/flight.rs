//! Flight SQL as a driver speaks it to the node's Flight server over loopback. The server's
//! tasks run on a runtime worker and the client on the calling thread. The recorded Finney
//! slice serves the literal and prepared statement cases. A generated store retaining genesis
//! serves the unbounded raw state queries for one and 10,000 rows.
mod fixture;

use crate::slice;

use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::{Action, CancelFlightInfoRequest, FlightInfo};
use core::time::Duration;
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_node::{flight, service};
use shukuzo_sql::flight::{MAX_CONNECTIONS, Server};
use shukuzo_sql::session::Head;
use shukuzo_store::Store;
use shukuzo_test_utils::bench::bench;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tonic::transport::Channel;

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;
/// The node's pool of one query and of the queries its Flight server holds at once.
const QUERY_BYTES: usize = 64 << 20;
const FLIGHT_BYTES: usize = 1 << 30;

pub(crate) fn run() {
    let slice = shukuzo_test_support::slice::slice();
    let last = slice.blocks.last().unwrap().header.number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    {
        let built = slice::build(BLOCKS_PER_FILE, &crate::RANDOMNESS);
        serve(built.store, |runtime, channel| {
            literals(runtime, channel, open, slice.first.0.number)
        });
    }
    let (_directory, store) = fixture::complete(BLOCKS_PER_FILE);
    serve(store, state);
}

fn serve(store: Arc<Store>, run: impl FnOnce(&Runtime, Channel)) {
    // reason: the server's tasks and the partitions its statements spawn run on the runtime's
    // worker, so the calling thread runs the client alone.
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    // As the node serves Flight SQL, without the runtime calls a node's executor declares.
    let queries = FLIGHT_BYTES / QUERY_BYTES;
    let hasher = *store.hasher();
    let server = Server::new(Arc::new(Head::new(store)), QUERY_BYTES, queries, None).with_serving(
        Arc::new(tokio::sync::Semaphore::new(queries)),
        queries,
        service::TARGET,
    );
    let serving = runtime.spawn(flight::serve(
        vec![listener],
        server,
        Duration::from_secs(10),
        Duration::from_secs(3600),
        FLIGHT_BYTES / MAX_CONNECTIONS,
        hasher,
    ));
    let channel = runtime.block_on(Channel::from_shared(uri).unwrap().connect()).unwrap();
    run(&runtime, channel);
    serving.abort();
}

fn rows(
    runtime: &Runtime,
    client: &mut FlightSqlServiceClient<Channel>,
    info: FlightInfo,
) -> usize {
    let ticket = info.endpoint[0].ticket.clone().unwrap();
    runtime.block_on(async {
        client
            .do_get(ticket)
            .await
            .unwrap()
            .try_fold(0, |rows, batch| core::future::ready(Ok(rows + batch.num_rows())))
            .await
            .unwrap()
    })
}

fn literals(runtime: &Runtime, channel: Channel, open: u32, first: u32) {
    let mut client = FlightSqlServiceClient::new(channel.clone());
    bench("Flight GetFlightInfo of SELECT 1, cancelled", 500, || {
        runtime.block_on(async {
            let info = client.execute("SELECT 1".into(), None).await.unwrap();
            let cancel = CancelFlightInfoRequest::new(info).encode_to_vec();
            client
                .do_action(Action::new("CancelFlightInfo", cancel))
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap()
        })
    });
    bench("Flight SELECT 1", 100, || {
        let info = runtime.block_on(client.execute("SELECT 1".into(), None)).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
    });
    for (place, block) in
        [("open", open), ("closed", open - BLOCKS_PER_FILE / 2), ("oldest", first + 1)]
    {
        let mut at = FlightSqlServiceClient::new(channel.clone());
        at.set_header("shukuzo-at", block.to_string());
        bench(&format!("Flight SELECT 1 {place}"), 100, || {
            let info = runtime.block_on(at.execute("SELECT 1".into(), None)).unwrap();
            assert_eq!(rows(runtime, &mut at, info), 1);
        });
    }
    bench("Flight prepared SELECT 1", 100, || {
        let mut prepared = runtime.block_on(client.prepare("SELECT 1".into(), None)).unwrap();
        let info = runtime.block_on(prepared.execute()).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
        runtime.block_on(prepared.close()).unwrap();
    });
    let mut prepared = runtime.block_on(client.prepare("SELECT 1".into(), None)).unwrap();
    bench("Flight prepared SELECT 1 executed again", 100, || {
        let info = runtime.block_on(prepared.execute()).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
    });
    runtime.block_on(prepared.close()).unwrap();
}

fn state(runtime: &Runtime, channel: Channel) {
    let mut client = FlightSqlServiceClient::new(channel);
    for (name, sql, expected) in [
        ("Flight state LIMIT 1", "SELECT * FROM state LIMIT 1", 1),
        ("Flight state LIMIT 10,000", "SELECT * FROM state LIMIT 10000", 10_000),
    ] {
        bench(name, 5, || {
            let info = runtime.block_on(client.execute(sql.into(), None)).unwrap();
            assert_eq!(rows(runtime, &mut client, info), expected);
        });
    }
}
