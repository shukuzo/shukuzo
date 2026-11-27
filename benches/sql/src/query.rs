use crate::memory;

use arrow::array::RecordBatchReader;
use arrow::compute::concat_batches;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, ParamValues};
use shukuzo_sql::session::{Head, Session};
use shukuzo_store::finality::Finalized;
use tokio::runtime::Runtime;

pub(crate) type Reader = Box<dyn RecordBatchReader + Send>;

pub(crate) fn runtime() -> Runtime {
    tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap()
}

pub(crate) fn session(
    owner: &Head,
    head: Finalized,
) -> impl Future<Output = Result<Session, DataFusionError>> + '_ {
    Session::new(owner, head, memory::QUERY_BYTES)
}

pub(crate) fn execute(
    session: Session,
    sql: &str,
) -> impl Future<Output = Result<Reader, DataFusionError>> + '_ {
    session.execute(sql, ParamValues::List(Vec::new()))
}

pub(crate) fn plan(runtime: &Runtime, owner: &Head, head: &Finalized, sql: &str) -> Reader {
    runtime.block_on(async {
        execute(session(owner, head.clone()).await.unwrap(), sql).await.unwrap()
    })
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
