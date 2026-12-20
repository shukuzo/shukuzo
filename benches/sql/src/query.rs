use core::time::Duration;
use std::sync::{Arc, Barrier};

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use arrow_flight::{FlightData, FlightDescriptor};
use datafusion::common::DataFusionError;
use futures::{Stream, StreamExt as _, TryStreamExt as _};
use prost::Message as _;
use shukuzo_sql::flight::Server;
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use tokio::runtime::Runtime;
use tonic::{Code, Request, Status};

pub(crate) type Reader = Box<dyn RecordBatchReader + Send>;

/// Blocking threads started with the runtime, more than any statement here holds at once.
const BLOCKING_THREADS: usize = 8;

/// One worker, and a blocking pool started at its working size whose threads stay: Tokio starts
/// another thread whenever the last one has delivered its result but is not yet idle again, and that
/// start is the pool's growth, not the measured statement's work. Each thread has also made its first
/// blocking wait, which allocates its Tokio parker, so the threads a statement happens to land on
/// all cost the same.
pub(crate) fn runtime() -> Runtime {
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

/// Worker-pool Flight SQL owner for SQL benchmarks.
pub(crate) struct Head {
    loopback: crate::loopback::Loopback,
    runtime: Arc<Runtime>,
}

impl Head {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        let runtime = Arc::new(runtime());
        let loopback = crate::loopback::Loopback::new(store, &runtime, std::io::stderr());
        Self { loopback, runtime }
    }

    pub(crate) fn server(&self) -> Server {
        self.loopback.server()
    }

    pub(crate) fn session(&self, at: Option<u32>) -> Session {
        Session {
            runtime: Arc::clone(&self.runtime),
            server: self.server(),
            at_header: at.map(|number| number.to_string()),
        }
    }
}

pub(crate) struct Session {
    runtime: Arc<Runtime>,
    server: Server,
    at_header: Option<String>,
}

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

impl Session {
    pub(crate) fn execute(&self, sql: &str) -> Result<Reader, DataFusionError> {
        let descriptor = FlightDescriptor::new_cmd(
            CommandStatementQuery { query: sql.to_owned(), transaction_id: None }
                .as_any()
                .encode_to_vec(),
        );
        let mut request = Request::new(descriptor);
        if let Some(header) = &self.at_header {
            let _ = request.metadata_mut().insert("shukuzo-at", header.parse().unwrap());
        }
        let (schema, batches) = self.runtime.block_on(async {
            let stream = data(&self.server, request)
                .await
                .map_err(|status| DataFusionError::Execution(status.message().to_owned()))?;
            let mut decoder = FlightDataDecoder::new(stream.map_err(Into::into));
            let mut schema = None;
            let mut batches = Vec::new();
            while let Some(item) = decoder
                .try_next()
                .await
                .map_err(|error| DataFusionError::Execution(format!("{error}")))?
            {
                match item.payload {
                    DecodedPayload::Schema(found) => schema = Some(found),
                    DecodedPayload::RecordBatch(batch) => batches.push(batch),
                    DecodedPayload::None => {}
                }
            }
            Ok::<_, DataFusionError>((schema.expect("Flight stream yields a schema"), batches))
        })?;
        Ok(Box::new(RecordBatchIterator::new(batches.into_iter().map(Ok), schema)))
    }
}

pub(crate) fn plan(owner: &Head, head: &Finalized, sql: &str) -> Reader {
    owner.session(Some(head.header().number)).execute(sql).unwrap()
}

pub(crate) fn collect(reader: Reader) -> Vec<RecordBatch> {
    reader.collect::<Result<Vec<_>, _>>().unwrap()
}

pub(crate) fn answer(owner: &Head, head: &Finalized, sql: &str) -> Vec<RecordBatch> {
    collect(plan(owner, head, sql))
}

pub(crate) fn batches(owner: &Head, head: &Finalized, sql: &str) -> (SchemaRef, Vec<RecordBatch>) {
    let reader = plan(owner, head, sql);
    let schema = reader.schema();
    (schema, collect(reader))
}

pub(crate) fn batch(owner: &Head, head: &Finalized, sql: &str) -> RecordBatch {
    let (schema, batches) = batches(owner, head, sql);
    arrow::compute::concat_batches(&schema, &batches).unwrap()
}

pub(crate) fn rows(reader: Reader) -> usize {
    reader.map(|batch| batch.unwrap().num_rows()).sum()
}
