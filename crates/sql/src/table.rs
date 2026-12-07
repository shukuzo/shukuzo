use crate::tables::Tables;
use arrow::array::{
    ArrayRef, FixedSizeBinaryArray, RecordBatch, RecordBatchOptions, StringArray, UInt16Array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, SchemaRef};
use core::ops::{Range, RangeInclusive};
use core::pin::Pin;
use datafusion::catalog::MemTable;
use datafusion::catalog::view::ViewTable;
use datafusion::common::runtime::SpawnedTask;
use datafusion::common::{DataFusionError, Result};
use datafusion::datasource::empty::EmptyTable;
use datafusion::datasource::provider_as_source;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::prelude::col;
use futures::TryStreamExt as _;
use shukuzo_core::memory::{Budget, Charge, MemoryError};

use std::sync::Arc;

pub(crate) use shukuzo_store::import::BATCH_BYTES;

/// Below this many work units a scan stays on one worker.
pub(crate) const MIN_PARALLEL_WORK: u64 = 64;
const MIN_PARTITION_WORK: u64 = 8;

/// Leaves short scans on one worker and keeps each split large enough to do useful work.
pub(crate) fn partitions(work: u64, target: usize) -> usize {
    if work < MIN_PARALLEL_WORK {
        return 1;
    }
    target.max(1).min(usize::try_from(work / MIN_PARTITION_WORK).unwrap_or(usize::MAX))
}

/// Work indices assigned to one partition. Dividing before multiplying keeps the cuts in range.
pub(crate) fn partition(work: u64, part: usize, count: usize) -> Range<u64> {
    let part = u64::try_from(part).expect("a partition index fits u64");
    let count = u64::try_from(count).expect("a partition count fits u64");
    let base = work / count;
    let remainder = work % count;
    let start = part * base + part.min(remainder);
    let end = start + base + u64::from(part < remainder);
    start..end
}

pub(crate) fn block_count(blocks: &RangeInclusive<u32>) -> u64 {
    (u64::from(*blocks.end()) + 1).saturating_sub(u64::from(*blocks.start()))
}

pub(crate) fn block_partition(
    blocks: &RangeInclusive<u32>,
    part: usize,
    count: usize,
) -> RangeInclusive<u32> {
    let offsets = partition(block_count(blocks), part, count);
    let first = u64::from(*blocks.start());
    let start = u32::try_from(first + offsets.start).expect("the cut is inside the block range");
    let end = u32::try_from(first + offsets.end - 1).expect("the cut is inside the block range");
    start..=end
}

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
    active: Arc<dyn Fn() -> bool + Send + Sync>,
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

#[clippy::has_significant_drop]
struct Cancellation(
    #[expect(
        clippy::disallowed_types,
        reason = "the consumer's drop clears the flag that the producing task polls"
    )]
    Arc<core::sync::atomic::AtomicBool>,
);

impl Drop for Cancellation {
    fn drop(&mut self) {
        // reason: the flag only stops the producer, which publishes no memory through it.
        self.0.store(false, core::sync::atomic::Ordering::Release);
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
    #[expect(
        clippy::disallowed_types,
        reason = "the stream's drop clears the flag that the producing task polls"
    )]
    let alive = Arc::new(core::sync::atomic::AtomicBool::new(true));
    let cancellation = Cancellation(Arc::clone(&alive));
    // reason: the flag only stops the producer, which reads no memory published through it.
    let initial: Batches<_, I> = Batches {
        source: Source::New(initialize),
        pending,
        context,
        active: Arc::new(move || alive.load(core::sync::atomic::Ordering::Acquire)),
        observation: Observation::default(),
    };
    let batches = futures::stream::try_unfold(initial, async move |mut state| {
        let control = state
            .context
            .session_config()
            .get_extension::<crate::session::control::StatementControl>();
        let permit = match state.context.session_config().get_extension::<tokio::sync::Semaphore>()
        {
            Some(reads) => Some(crate::session::control::owned_permit(&reads).await),
            None => None,
        };
        SpawnedTask::spawn_blocking(move || {
            let _permit_guard = permit;
            if let Some(control) = &control {
                control.check()?;
            }
            if !(state.active)() {
                return Ok(None);
            }
            if matches!(state.source, Source::New(_)) {
                state.observation = observe_start(&state.context);
            }
            let mut source = match state.source {
                Source::New(start) => start(&state.pending, Arc::clone(&state.active))?,
                Source::Rows(source) => source,
            };
            let Some(batch) = source.next().transpose()? else { return Ok(None) };
            state.source = Source::Rows(source);
            state.observe_rows(batch.num_rows());
            Ok(Some((batch, state)))
        })
        .join_unwind()
        .await
        .map_err(|error| DataFusionError::ExecutionJoin(Box::new(error)))?
    });
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        batches.map_ok(move |batch| {
            let _cancellation_guard = &cancellation;
            batch
        }),
    ))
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

/// The union of `plans`, none for no plan.
pub(crate) fn union(
    plans: impl IntoIterator<Item = Result<LogicalPlan>>,
) -> Result<Option<LogicalPlan>> {
    let mut plans = plans.into_iter();
    let Some(first) = plans.next() else { return Ok(None) };
    let mut plan = LogicalPlanBuilder::from(first?);
    for next in plans {
        plan = plan.union(next?)?;
    }
    Ok(Some(plan.build()?))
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

    fn started(observations: &Arc<Observations>) -> Production {
        // reason: the count is a statistic; no other memory is published through it.
        let _ = observations.starts.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
        Production(Arc::clone(observations))
    }

    /// The stream of batches `produce` emits from a blocking task. Each batch is charged to the
    /// query's pool until the consumer takes it. The callback's reservation also owns any returned
    /// buffers it builds, so enqueueing them does not charge those buffers again. The producer waits
    /// before constructing another batch; `emit` returns false once the consumer has gone.
    pub(crate) fn produce(
        name: &'static str,
        schema: SchemaRef,
        context: &TaskContext,
        produce: impl FnOnce(
            &mut dyn FnMut(RecordBatch) -> Result<bool>,
            &(dyn Fn() -> bool + Sync),
            &Arc<MemoryReservation>,
        ) -> Result<()>
        + Send
        + 'static,
    ) -> SendableRecordBatchStream {
        let mut output = datafusion::physical_plan::stream::RecordBatchReceiverStream::builder(
            Arc::clone(&schema),
            IN_FLIGHT_BATCHES,
        );
        let (released, mut consumed) = tokio::sync::mpsc::channel(IN_FLIGHT_BATCHES);
        let sender = output.tx();
        let pending = Arc::new(MemoryConsumer::new(name).register(context.memory_pool()));
        let observations = context.session_config().get_extension::<Observations>();
        // reason: the producer blocks while its one batch awaits the consumer, and ends at its next
        // emit after the consumer drops the stream.
        output.spawn_blocking(move || {
            let _production_guard = observations.as_ref().map(started);
            produce(
                &mut |batch| {
                    if let Some(observations) = &observations {
                        // reason: the count is a statistic; no other memory is published through it.
                        let _ = observations
                            .rows
                            .fetch_add(batch.num_rows(), core::sync::atomic::Ordering::SeqCst);
                    }
                    let retained = pending.size();
                    let bytes = batch_bytes(&batch);
                    pending.try_resize(retained.max(bytes))?;
                    // reason: tokio mpsc: blocking_send fails only when the consumer dropped the stream, which stops the producer.
                    let open = sender.blocking_send(Ok(batch)).is_ok()
                        && consumed.blocking_recv().is_some();
                    pending.try_resize(retained)?;
                    Ok(open)
                },
                &|| sender.is_closed(),
                &pending,
            )
        });
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            output.build().map_ok(move |batch| {
                // reason: the sole producer waits for this acknowledgement; a dropped producer
                // needs none. The producer then releases its queue charge before constructing the next batch.
                released.try_send(()).unwrap_or(());
                batch
            }),
        ))
    }
}
