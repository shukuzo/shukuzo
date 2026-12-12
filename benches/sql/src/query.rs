use crate::memory;

use arrow::array::RecordBatchReader;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use core::time::Duration;
use datafusion::common::{DataFusionError, ParamValues};
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::finality::Finalized;
use std::sync::{Arc, Barrier};
use tokio::runtime::Runtime;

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

pub(crate) fn session(owner: &Head, head: Finalized) -> Result<Session, DataFusionError> {
    Session::new(owner, head, memory::QUERY_BYTES)
}

pub(crate) fn execute(
    session: Session,
    sql: &str,
) -> impl Future<Output = Result<Reader, DataFusionError>> + '_ {
    session.execute(sql, ParamValues::List(Vec::new()))
}

pub(crate) fn plan(runtime: &Runtime, owner: &Head, head: &Finalized, sql: &str) -> Reader {
    runtime.block_on(async { execute(session(owner, head.clone()).unwrap(), sql).await.unwrap() })
}

pub(crate) fn drain(reader: Reader) -> Vec<RecordBatch> {
    reader.collect::<Result<Vec<_>, _>>().unwrap()
}

pub(crate) fn collect(runtime: &Runtime, reader: Reader) -> Vec<RecordBatch> {
    let _entered = runtime.enter();
    drain(reader)
}

pub(crate) fn answer(
    runtime: &Runtime,
    owner: &Head,
    head: &Finalized,
    sql: &str,
) -> Vec<RecordBatch> {
    collect(runtime, plan(runtime, owner, head, sql))
}

pub(crate) fn batches(
    runtime: &Runtime,
    owner: &Head,
    head: &Finalized,
    sql: &str,
) -> (SchemaRef, Vec<RecordBatch>) {
    let reader = plan(runtime, owner, head, sql);
    let schema = reader.schema();
    (schema, collect(runtime, reader))
}

pub(crate) fn batch(runtime: &Runtime, owner: &Head, head: &Finalized, sql: &str) -> RecordBatch {
    let reader = plan(runtime, owner, head, sql);
    let schema = reader.schema();
    let _entered = runtime.enter();
    let batches = drain(reader);
    concat_batches(&schema, &batches).unwrap()
}

pub(crate) fn rows(runtime: &Runtime, reader: Reader) -> usize {
    let _entered = runtime.enter();
    reader.map(|batch| batch.unwrap().num_rows()).sum()
}
