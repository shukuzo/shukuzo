use core::time::Duration;
use std::sync::{Arc, Barrier};

use arrow::array::{RecordBatchIterator, RecordBatchReader};
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use arrow_flight::FlightDescriptor;
use arrow_flight::decode::{DecodedPayload, FlightDataDecoder};
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService as _;
use arrow_flight::sql::{CommandStatementQuery, ProstMessageExt as _};
use datafusion::common::DataFusionError;
use futures::TryStreamExt as _;
use prost::Message as _;
use shukuzo_core::block::Block;
use shukuzo_sql::boundary::ReadGate;
use shukuzo_sql::flight::{self, Server};
use shukuzo_store::Store;
use shukuzo_store::finality::Finalized;
use shukuzo_workers::pool::{self, Limits};
use sp_runtime::generic::BlockId;
use tokio::runtime::Runtime;
use tonic::Request;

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
    runtime: Arc<Runtime>,
    server: Server,
    #[expect(dead_code, reason = "keeps loopback Flight boundary tasks alive while serving")]
    loopback: shukuzo_flight::flight::LocalFlight,
    supervisor: tokio::task::JoinHandle<()>,
}

impl Head {
    pub(crate) fn new(store: Arc<Store>) -> Self {
        let runtime = Arc::new(runtime());
        let cpus = core::num::NonZero::new(2).unwrap();
        let limits = Limits {
            query_memory: 2 << 30,
            query_bytes: flight::QUERY_BYTES,
            stack_bytes: flight::STACK_BYTES,
            call_bytes: shukuzo_sql::boundary::CALL_BYTES,
            cpus,
            pre_fork: 2,
        };
        let gate = ReadGate::new(cpus);
        let (pool, supervisor) =
            pool::channel(&limits, flight::declaration_key(&store).unwrap()).unwrap();
        let loader = flight::DeclarationLoader::new(
            Arc::clone(&store),
            gate.clone(),
            runtime.handle().clone(),
        );
        let (_, running) = runtime.block_on(supervisor.start(|key| loader.load(key))).unwrap();
        let supervisor = runtime.spawn(async move {
            let mut stderr = std::io::stderr();
            let _ = running.run(|key| loader.load(key), |_| {}, &mut stderr).await;
        });
        let (server, loopback) = shukuzo_flight::flight::loopback_server(
            store,
            pool,
            gate,
            runtime.handle().clone(),
            4,
            None,
        );
        Self { runtime, server, loopback, supervisor }
    }

    pub(crate) fn server(&self) -> Server {
        self.server.clone()
    }

    pub(crate) fn session(
        &self,
        at: Option<&BlockId<Block>>,
        _bytes: usize,
    ) -> Result<Option<Session>, DataFusionError> {
        let at_header = at.map(|id| match id {
            BlockId::Number(number) => format!("{number}"),
            BlockId::Hash(hash) => format!("{hash:#x}"),
        });
        Ok(Some(Session {
            runtime: Arc::clone(&self.runtime),
            server: self.server.clone(),
            at_header,
        }))
    }
}

impl Drop for Head {
    fn drop(&mut self) {
        self.supervisor.abort();
    }
}

pub(crate) struct Session {
    runtime: Arc<Runtime>,
    server: Server,
    at_header: Option<String>,
}

impl Session {
    pub(crate) fn execute(
        &self,
        sql: &str,
        _parameters: Vec<datafusion::common::ScalarValue>,
    ) -> Result<Reader, DataFusionError> {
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
            let info = self
                .server
                .get_flight_info(request)
                .await
                .map_err(|status| DataFusionError::Execution(status.message().to_owned()))?
                .into_inner();
            let ticket = info.endpoint[0].ticket.clone().unwrap();
            let stream = self
                .server
                .do_get(Request::new(ticket))
                .await
                .map_err(|status| DataFusionError::Execution(status.message().to_owned()))?
                .into_inner();
            let mut decoder = FlightDataDecoder::new(
                stream.map_err(|status| FlightError::Tonic(Box::new(status))),
            );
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

pub(crate) fn session(owner: &Head, head: Finalized) -> Result<Session, DataFusionError> {
    let at = BlockId::Number(head.header().number);
    Ok(owner.session(Some(&at), 0)?.expect("finalized head exists"))
}

pub(crate) fn plan(owner: &Head, head: &Finalized, sql: &str) -> Reader {
    session(owner, head.clone()).unwrap().execute(sql, Vec::new()).unwrap()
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
