use core::time::Duration;
use std::sync::{Arc, Barrier};

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow_flight::decode::FlightRecordBatchStream;
use arrow_flight::encode::{DictionaryHandling, FlightDataEncoderBuilder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightData, FlightDescriptor, FlightInfo};
use futures::{Stream, StreamExt as _, TryStreamExt as _, stream};
use prost::Message as _;
use shukuzo_sql::flight::Server;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use tokio::runtime::Runtime;
use tonic::{Code, Request, Status};

/// Blocking threads started with the runtime, more than any statement here holds at once.
const BLOCKING_THREADS: usize = 8;

/// One worker, and a blocking pool started at its working size whose threads stay: Tokio starts
/// another thread whenever the last one has delivered its result but is not yet idle again, and that
/// start is the pool's growth, not the measured statement's work. Each thread has also made its first
/// blocking wait, which allocates its Tokio parker, so the threads a statement happens to land on
/// all cost the same.
fn runtime() -> Runtime {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .thread_keep_alive(Duration::MAX)
        .enable_all()
        .build()
        .unwrap();
    let started = Arc::new(Barrier::new(BLOCKING_THREADS + 1));
    let mut threads = Vec::with_capacity(BLOCKING_THREADS);
    for _ in 0..BLOCKING_THREADS {
        let started = Arc::clone(&started);
        threads.push(runtime.spawn_blocking(move || {
            let _ = started.wait();
            let (sent, received) = tokio::sync::oneshot::channel();
            let _ = sent.send(());
            let _ = received.blocking_recv();
        }));
    }
    let _ = started.wait();
    for thread in threads {
        runtime.block_on(thread).unwrap();
    }
    runtime
}

/// The Flight SQL server over one store, its query workers and the runtime they are served on.
pub(crate) struct Head {
    loopback: crate::loopback::Loopback,
    /// The runtime the server's own tasks run on.
    pub runtime: Runtime,
}

impl Head {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        let runtime = runtime();
        let loopback = crate::loopback::Loopback::new(store, &runtime, std::io::stderr());
        Self { loopback, runtime }
    }

    pub(crate) fn server(&self) -> Server {
        self.loopback.server()
    }
}

/// The command of the statement `sql`.
pub(crate) fn descriptor(sql: &str) -> FlightDescriptor {
    FlightDescriptor::new_cmd(
        CommandStatementQuery { query: sql.to_owned(), transaction_id: None }
            .as_any()
            .encode_to_vec(),
    )
}

fn request(head: &Finalized, sql: &str) -> Request<FlightDescriptor> {
    let mut request = Request::new(descriptor(sql));
    let _ = request.metadata_mut().insert("shukuzo-at", head.header().number.into());
    request
}

/// The messages that answer one command, described and then fetched as a client does.
pub(crate) async fn data(
    server: &Server,
    request: Request<FlightDescriptor>,
) -> Result<impl Stream<Item = Result<FlightData, Status>> + use<>, Status> {
    let info = server.get_flight_info(request).await?.into_inner();
    let ticket = info.endpoint.into_iter().next().unwrap().ticket.unwrap();
    let stream = server.do_get(Request::new(ticket)).await?.into_inner();
    // Tonic consumes the final OK cost trailer on the wire.
    Ok(stream.take_while(|item| {
        core::future::ready(!matches!(item, Err(status) if status.code() == Code::Ok))
    }))
}

/// Plans `sql` at `head` without running it.
pub(crate) fn plan(owner: &Head, head: &Finalized, sql: &str) -> FlightInfo {
    owner.runtime.block_on(owner.server().get_flight_info(request(head, sql))).unwrap().into_inner()
}

/// Every message that answers `request`.
pub(crate) fn served(owner: &Head, request: Request<FlightDescriptor>) -> Vec<FlightData> {
    owner.runtime.block_on(async {
        data(&owner.server(), request).await.unwrap().try_collect().await.unwrap()
    })
}

/// The messages the Arrow Flight encoder makes of `batches` under the server's options.
pub(crate) fn encoded(
    owner: &Head,
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
) -> Vec<FlightData> {
    let encoder = FlightDataEncoderBuilder::new()
        .with_schema(Arc::clone(schema))
        .with_dictionary_handling(DictionaryHandling::Resend)
        .build(stream::iter(batches.into_iter().map(Ok)));
    owner.runtime.block_on(encoder.try_collect()).unwrap()
}

/// The schema and every batch of the answer to `sql` at `head`.
pub(crate) fn batches(owner: &Head, head: &Finalized, sql: &str) -> (SchemaRef, Vec<RecordBatch>) {
    read(owner, request(head, sql))
}

/// The schema and every batch of the answer to `request`.
pub(crate) fn read(
    owner: &Head,
    request: Request<FlightDescriptor>,
) -> (SchemaRef, Vec<RecordBatch>) {
    owner.runtime.block_on(async {
        let data = data(&owner.server(), request).await.unwrap();
        let mut stream = FlightRecordBatchStream::new_from_flight_data(data.map_err(Into::into));
        let batches = (&mut stream).try_collect().await.unwrap();
        (Arc::clone(stream.schema().unwrap()), batches)
    })
}

pub(crate) fn answer(owner: &Head, head: &Finalized, sql: &str) -> Vec<RecordBatch> {
    batches(owner, head, sql).1
}

pub(crate) fn batch(owner: &Head, head: &Finalized, sql: &str) -> RecordBatch {
    let (schema, batches) = batches(owner, head, sql);
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

pub(crate) fn rows(owner: &Head, head: &Finalized, sql: &str) -> usize {
    answer(owner, head, sql).iter().map(RecordBatch::num_rows).sum()
}
