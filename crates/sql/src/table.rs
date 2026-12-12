use crate::tables::Tables;
use arrow::array::{
    ArrayRef, FixedSizeBinaryArray, RecordBatch, RecordBatchOptions, StringArray, UInt16Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, SchemaRef};
use core::pin::Pin;
use datafusion::catalog::MemTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::Result;
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::col;
use shukuzo_core::memory::{Budget, Charge, MemoryError};

use std::sync::Arc;

pub(crate) use shukuzo_store::import::BATCH_BYTES;

/// A decoder's account in its own `DataFusion` reservation. The pool decides each growth.
pub(crate) fn budget(
    memory: Arc<MemoryReservation>,
) -> Result<Arc<Budget>, shukuzo_store::StoreError> {
    let budget = Budget::with_reservation(usize::MAX, move |bytes| {
        memory.try_resize(bytes).map_err(|error| MemoryError::Reservation(Box::new(error)))
    })?;
    Ok(Arc::new(budget))
}

/// The charge of a query operator whose arrays live in `memory`.
pub(crate) fn charge(memory: Arc<MemoryReservation>) -> Result<Charge> {
    let budget = budget(memory).map_err(crate::error::external("SQL memory"))?;
    budget
        .charge(0)
        .map_err(shukuzo_store::StoreError::from)
        .map_err(crate::error::external("SQL memory"))
}

/// A query operator's reservation, which each allocation of a result it publishes takes a share
/// of.
#[derive(Debug)]
pub(crate) struct Reserved(MemoryReservation);

impl Reserved {
    pub(crate) const fn new(reservation: MemoryReservation) -> Self {
        Self(reservation)
    }
}

impl shukuzo_store::schema::output::Grant for Reserved {
    fn admit(&mut self, bytes: usize) -> core::result::Result<(), shukuzo_store::StoreError> {
        self.0
            .try_resize(bytes)
            .map_err(|error| shukuzo_store::StoreError::MemoryAdmission(Box::new(error)))
    }

    fn take(&mut self, bytes: usize) -> Self {
        Self(self.0.split(bytes))
    }

    fn held(&self) -> usize {
        self.0.size()
    }

    fn settle(&mut self, bytes: usize) {
        if self.0.try_resize(bytes).is_err() {
            // A refused growth keeps the bytes this result was charged for.
        }
    }
}

enum Source<F, I> {
    New(F),
    Rows(I),
}

struct Batches<F, I> {
    source: Source<F, I>,
    pending: Arc<MemoryReservation>,
    context: Arc<TaskContext>,
    observation: Observation,
}

cfg_select! {
    test => {
        /// What a probe keeps of a production until it ends.
        type Observation = Option<Box<dyn Fn(usize) + Send + Sync>>;
    }
    _ => {
        /// Nothing: production keeps nothing of a production.
        type Observation = ();
    }
}

/// An iterator or stream and the resources kept while it yields items.
pub(crate) struct Held<T, G> {
    values: T,
    _guard: G,
}

pub(crate) fn holding<T, G>(values: T, guard: G) -> Held<T, G> {
    Held { values, _guard: guard }
}

impl<I: Iterator, G> Iterator for Held<I, G> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.values.next()
    }
}

impl<S: futures::Stream + Unpin, G: Unpin> futures::Stream for Held<S, G> {
    type Item = S::Item;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<Self::Item>> {
        Pin::new(&mut self.values).poll_next(cx)
    }
}

/// Transfers each freshly produced batch from the producer reservation to its Arrow buffers.
pub(crate) fn stream<I: Iterator<Item = Result<RecordBatch>> + Send + 'static>(
    name: &'static str,
    schema: SchemaRef,
    context: Arc<TaskContext>,
    initialize: impl FnOnce(&Arc<MemoryReservation>, Arc<dyn Fn() -> bool + Send + Sync>) -> Result<I>
    + Send
    + 'static,
) -> SendableRecordBatchStream {
    published_stream(name, schema, context, move |pending, active| {
        let rows = initialize(pending, active)?;
        let pending = Arc::clone(pending);
        Ok(rows.map(move |row| publish(row, &pending)))
    })
}

fn publish(row: Result<RecordBatch>, pending: &MemoryReservation) -> Result<RecordBatch> {
    let batch = row?;
    let bytes = batch.get_array_memory_size();
    pending.try_resize(pending.size().max(bytes))?;
    shukuzo_store::schema::output::owned(batch, Reserved::new(pending.split(bytes)))
        .map_err(crate::error::external("SQL result"))
}

/// Advances an iterator whose output already owns its reservation, including across slices.
pub(crate) fn published_stream<I: Iterator<Item = Result<RecordBatch>> + Send + 'static>(
    name: &'static str,
    schema: SchemaRef,
    context: Arc<TaskContext>,
    initialize: impl FnOnce(&Arc<MemoryReservation>, Arc<dyn Fn() -> bool + Send + Sync>) -> Result<I>
    + Send
    + 'static,
) -> SendableRecordBatchStream {
    let pending = Arc::new(MemoryConsumer::new(name).register(context.memory_pool()));
    let initial: Batches<_, I> = Batches {
        source: Source::New(initialize),
        pending,
        context,
        observation: Observation::default(),
    };
    let batches =
        futures::stream::try_unfold(initial, |state| core::future::ready(state.advance()));
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

impl<
    F: FnOnce(&Arc<MemoryReservation>, Arc<dyn Fn() -> bool + Send + Sync>) -> Result<I>,
    I: Iterator<Item = Result<RecordBatch>>,
> Batches<F, I>
{
    /// The next batch, made in the poll that asks for it, and the state after it.
    fn advance(mut self) -> Result<Option<(RecordBatch, Self)>> {
        let mut source = match self.source {
            Source::New(start) => {
                self.observation = observe_start(&self.context);
                // reason: each batch is made inside its reader's poll, so the reader is there
                // for as long as the source runs.
                start(&self.pending, Arc::new(|| true))?
            }
            Source::Rows(source) => source,
        };
        let Some(batch) = source.next().transpose()? else { return Ok(None) };
        self.source = Source::Rows(source);
        self.observe_rows(batch.num_rows());
        Ok(Some((batch, self)))
    }
}

/// Records the start of a production, for the tests that count them.
fn observe_start(context: &TaskContext) -> Observation {
    cfg_select! {
        test => tests::observe(context),
        _ => {
            let _ = context;
        }
    }
}

impl<F, I> Batches<F, I> {
    /// Records the rows of this production, for the tests that count them.
    fn observe_rows(&self, rows: usize) {
        cfg_select! {
            test => tests::rows(&self.observation, rows),
            _ => {
                let _ = (&self.observation, rows);
            }
        }
    }
}

/// `schema` in the view types a typed read of its files produces.
pub(crate) fn views(schema: &SchemaRef) -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new_with_metadata(
        schema.fields().iter().map(|field| shukuzo_core::schema::view(field)).collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// `schema` for a read at one block, where the row that answers an absent key with its declared
/// value is of no write: `block` is nullable.
pub(crate) fn unwritten(schema: &SchemaRef) -> SchemaRef {
    let fields = schema.fields().iter().map(|field| match field.name().as_str() {
        "block" => Arc::new(field.as_ref().clone().with_nullable(true)),
        _ => Arc::clone(field),
    });
    Arc::new(arrow::datatypes::Schema::new_with_metadata(
        fields.collect::<Vec<_>>(),
        schema.metadata().clone(),
    ))
}

/// `batch` with each column cast to its field in the view `schema`.
pub(crate) fn view(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(batch.num_columns());
    // reason: `schema` is the view of the batch's own schema, one field for each of its columns.
    for (column, field) in batch.columns().iter().zip(schema.fields()) {
        columns.push(cast(column, field.data_type())?);
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(schema),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )?)
}

pub(crate) fn empty(schema: SchemaRef) -> Result<LogicalPlan> {
    LogicalPlanBuilder::scan("empty", provider_as_source(Arc::new(EmptyTable::new(schema))), None)?
        .build()
}

pub(crate) fn chains(tables: &Tables) -> Result<MemTable> {
    let chain = tables.store.chain();

    let genesis = chain.genesis().hash();
    let genesis_hash: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter([genesis.as_bytes()].into_iter())?);
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("genesis_hash", genesis_hash, false),
        ("name", Arc::new(StringArray::from(vec![chain.name()])), false),
        (
            "ss58_format",
            Arc::new(UInt16Array::from(vec![chain.ss58_format().map(u16::from)])),
            true,
        ),
        ("fork_id", Arc::new(StringArray::from(vec![chain.fork_id()])), true),
    ])?;

    MemTable::try_new(batch.schema(), vec![vec![batch]])
}

pub(crate) fn extrinsics(plan: LogicalPlan) -> Result<ViewTable> {
    let mut columns = vec![col("block"), col("index")];
    let field = plan.schema().field_with_unqualified_name("value")?;
    if let DataType::Struct(fields) = field.data_type() {
        columns.extend(
            fields.iter().map(|member| get_field(col("value"), member.name()).alias(member.name())),
        );
    } else {
        columns.push(col("value"));
    }
    columns.extend(
        plan.schema()
            .fields()
            .iter()
            .filter(|extra| crate::outcome::is_column(extra.name()))
            .map(|extra| col(extra.name())),
    );
    let plan = LogicalPlanBuilder::from(plan)
        .filter(col("index").is_not_null())?
        .project(columns)?
        .build()?;
    Ok(ViewTable::new(plan, None))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    /// Arrow's live array owners and the backing buffers counted once each.
    pub(crate) fn batch_bytes(batch: &RecordBatch) -> usize {
        let owners = batch
            .columns()
            .iter()
            .map(|column| column.get_array_memory_size() - column.get_buffer_memory_size())
            .sum::<usize>();
        datafusion::common::utils::memory::get_record_batch_memory_size(batch) + owners
    }

    pub(crate) const IN_FLIGHT_BATCHES: usize = 1;

    #[derive(Default)]
    #[expect(
        clippy::disallowed_types,
        reason = "scan threads add to the counts while the test reads them"
    )]
    pub(crate) struct Observations {
        pub starts: core::sync::atomic::AtomicUsize,
        pub rows: core::sync::atomic::AtomicUsize,
        pub finished: tokio::sync::Notify,
        pub completions: core::sync::atomic::AtomicUsize,
    }

    #[clippy::has_significant_drop]
    struct Production(Arc<Observations>);

    impl Drop for Production {
        fn drop(&mut self) {
            // reason: the test waits on `finished`, which orders the count before the wakeup.
            let _ = self.0.completions.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
            self.0.finished.notify_one();
        }
    }

    pub(crate) fn observe(context: &TaskContext) -> Observation {
        let observations = context.session_config().get_extension::<Observations>()?;
        // reason: the count is a statistic; no other memory is published through it.
        let _ = observations.starts.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
        let production = Production(observations);
        Some(Box::new(move |rows| {
            // reason: the count is a statistic; no other memory is published through it.
            let _ = production.0.rows.fetch_add(rows, core::sync::atomic::Ordering::SeqCst);
        }))
    }

    pub(crate) fn rows(observation: &Observation, rows: usize) {
        if let Some(record) = observation {
            record(rows);
        }
    }
}
