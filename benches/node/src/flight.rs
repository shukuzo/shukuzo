//! Flight SQL as a driver speaks it to the node's Flight server over loopback. The server's
//! tasks run on a runtime worker and the client on the calling thread. The recorded Finney
//! slice serves the literal and prepared statement cases.

use core::time::Duration;
use std::sync::Arc;

use arrow_flight::sql::client::FlightSqlServiceClient;
use arrow_flight::{Action, CancelFlightInfoRequest, FlightInfo};
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_flight::flight;
use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::Server;
use shukuzo_store::Store;
use shukuzo_workers::pool::{self, Limits};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tonic::transport::Channel;

use crate::slice;

/// The slice's file width: closed ranges and an open range above them.
const BLOCKS_PER_FILE: u32 = 32;
const FLIGHT_BYTES: usize = 1 << 30;

pub(crate) fn run() {
    let slice = shukuzo_test_support::slice::slice();
    let last = slice.blocks.last().unwrap().header.number;
    let open = last - (last + 1) % BLOCKS_PER_FILE + 1;
    let built = slice::build(BLOCKS_PER_FILE);
    serve(built.store, |runtime, channel| literals(runtime, channel, open, slice.first.0.number));
}

fn serve<F: FnOnce(&Runtime, Channel)>(store: Arc<Store>, run: F) {
    // reason: the server's tasks and the partitions its statements spawn run on the runtime's
    // worker, so the calling thread runs the client alone.
    let runtime =
        tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
    let listener = runtime.block_on(TcpListener::bind("127.0.0.1:0")).unwrap();
    let uri = format!("http://{}", listener.local_addr().unwrap());
    let cpus = core::num::NonZero::new(2).unwrap();
    let limits = Limits {
        query_memory: 2 << 30,
        query_bytes: shukuzo_sql::flight::QUERY_BYTES,
        stack_bytes: shukuzo_sql::flight::STACK_BYTES,
        call_bytes: shukuzo_sql::boundary::CALL_BYTES,
        cpus,
        pre_fork: 2,
    };
    let gate = ReadGate::new(cpus);
    let (pool, supervisor) =
        pool::channel(&limits, shukuzo_sql::flight::declaration_key(&store).unwrap()).unwrap();
    let loader = shukuzo_sql::flight::DeclarationLoader::new(
        Arc::clone(&store),
        gate.clone(),
        runtime.handle().clone(),
    );
    let (_, running) = runtime.block_on(supervisor.start(|key| loader.load(key))).unwrap();
    let supervisor = runtime.spawn(async move {
        let mut stderr = std::io::stderr();
        let _ = running.run(|key| loader.load(key), |_| {}, &mut stderr).await;
    });
    let server = Server::new(store, pool, gate, runtime.handle().clone(), None);
    let serving = runtime.spawn(flight::serve(
        vec![listener],
        server,
        Duration::from_secs(10),
        Duration::from_secs(3600),
        FLIGHT_BYTES,
    ));
    let channel = runtime.block_on(Channel::from_shared(uri).unwrap().connect()).unwrap();
    run(&runtime, channel);
    serving.abort();
    supervisor.abort();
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
    shukuzo_test_utils::bench::bench("Flight GetFlightInfo of SELECT 1, cancelled", 500, || {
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
    shukuzo_test_utils::bench::bench("Flight SELECT 1", 100, || {
        let info = runtime.block_on(client.execute("SELECT 1".into(), None)).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
    });
    for (place, block) in
        [("open", open), ("closed", open - BLOCKS_PER_FILE / 2), ("oldest", first + 1)]
    {
        let mut at = FlightSqlServiceClient::new(channel.clone());
        at.set_header("shukuzo-at", block.to_string());
        shukuzo_test_utils::bench::bench(&format!("Flight SELECT 1 {place}"), 100, || {
            let info = runtime.block_on(at.execute("SELECT 1".into(), None)).unwrap();
            assert_eq!(rows(runtime, &mut at, info), 1);
        });
    }
    shukuzo_test_utils::bench::bench("Flight prepared SELECT 1", 100, || {
        let mut prepared = runtime.block_on(client.prepare("SELECT 1".into(), None)).unwrap();
        let info = runtime.block_on(prepared.execute()).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
        runtime.block_on(prepared.close()).unwrap();
    });
    let mut prepared = runtime.block_on(client.prepare("SELECT 1".into(), None)).unwrap();
    shukuzo_test_utils::bench::bench("Flight prepared SELECT 1 executed again", 100, || {
        let info = runtime.block_on(prepared.execute()).unwrap();
        assert_eq!(rows(runtime, &mut client, info), 1);
    });
    runtime.block_on(prepared.close()).unwrap();
}
