use core::num::NonZeroUsize;
use core::pin::Pin;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray, UInt8Array, UInt16Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{MemTable, Session, TableProvider};
use datafusion::common::Result;
use datafusion::datasource::empty::EmptyTable;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, LogicalPlanBuilder, TableProviderFilterPushDown, TableType,
};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;

use crate::boundary::Open;

pub(crate) const BATCH_BYTES: usize = shukuzo_store::import::BATCH_BYTES;

pub(crate) fn batch_size(context: &TaskContext) -> NonZeroUsize {
    NonZeroUsize::new(context.session_config().batch_size())
        .expect("DataFusion requires a positive batch size")
}

pub(crate) fn delivered(
    limit: &mut Option<usize>,
    batch: Result<Option<RecordBatch>>,
) -> Option<Result<RecordBatch>> {
    if let Ok(Some(rows)) = &batch {
        if let Some(left) = limit {
            *left -= rows.num_rows();
        }
    } else {
        *limit = Some(0);
    }
    batch.transpose()
}

pub(crate) fn push<T>(
    items: &mut Vec<T>,
    item: T,
    charge: &mut shukuzo_core::memory::Charge,
) -> Result<(), shukuzo_core::memory::MemoryError> {
    if items.len() == items.capacity() {
        charge.reserve(items, items.capacity().max(1))?;
    }
    items.push(item);
    Ok(())
}

enum Source<F, I> {
    New(F),
    Rows(I),
}

struct Batches<F, I> {
    source: Source<F, I>,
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
    #[expect(dead_code, reason = "holds the resources until the iterator or stream drops")]
    guard: G,
}

pub(crate) fn holding<T, G>(values: T, guard: G) -> Held<T, G> {
    Held { values, guard }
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

/// Advances a batch iterator lazily on the first poll.
pub(crate) fn stream<
    I: Iterator<Item = Result<RecordBatch>> + Send + 'static,
    F: FnOnce() -> Result<I> + Send + 'static,
>(
    schema: SchemaRef,
    context: Arc<TaskContext>,
    initialize: F,
) -> SendableRecordBatchStream {
    let initial: Batches<_, I> =
        Batches { source: Source::New(initialize), context, observation: Observation::default() };
    let batches =
        futures::stream::try_unfold(initial, |state| core::future::ready(state.advance()));
    Box::pin(RecordBatchStreamAdapter::new(schema, batches))
}

impl<F: FnOnce() -> Result<I>, I: Iterator<Item = Result<RecordBatch>>> Batches<F, I> {
    /// The next batch, made in the poll that asks for it, and the state after it.
    fn advance(mut self) -> Result<Option<(RecordBatch, Self)>> {
        let mut source = match self.source {
            Source::New(start) => {
                self.observation = observe_start(&self.context);
                start()?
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

/// A relation without rows. Every filter holds on it, so planning over it does not add a
/// residual filter step.
#[derive(Debug)]
pub(crate) struct Empty(EmptyTable);

impl Empty {
    pub(crate) fn new(schema: SchemaRef) -> Self {
        Self(EmptyTable::new(schema))
    }
}

impl TableProvider for Empty {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }

    fn table_type(&self) -> TableType {
        self.0.table_type()
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }

    fn scan<
        'scan: 'async_trait,
        'state: 'async_trait,
        'proj: 'async_trait,
        'filt: 'async_trait,
        'async_trait,
    >(
        &'scan self,
        state: &'state dyn Session,
        projection: Option<&'proj [usize]>,
        filters: &'filt [Expr],
        limit: Option<usize>,
    ) -> Pin<Box<dyn Future<Output = Result<Arc<dyn ExecutionPlan>>> + Send + 'async_trait>>
    where
        Self: 'async_trait,
    {
        self.0.scan(state, projection, filters, limit)
    }
}

pub(crate) fn empty(schema: SchemaRef) -> Result<LogicalPlan> {
    LogicalPlanBuilder::scan(
        "empty",
        datafusion::datasource::provider_as_source(Arc::new(Empty::new(schema))),
        None,
    )?
    .build()
}

pub(crate) fn chains(chain: &Open) -> Result<MemTable> {
    let id: ArrayRef = Arc::new(StringArray::from(vec![chain.id.as_str()]));
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("id", id, false),
        ("name", Arc::new(StringArray::from(vec![chain.name.as_str()])), false),
        ("ss58_format", Arc::new(UInt16Array::from(vec![chain.ss58_format])), true),
        ("token_symbol", Arc::new(StringArray::from(vec![chain.token_symbol.as_deref()])), true),
        ("token_decimals", Arc::new(UInt8Array::from(vec![chain.token_decimals])), true),
    ])?;

    MemTable::try_new(batch.schema(), vec![vec![batch]])
}

pub(crate) fn body_fields(schema: &SchemaRef) -> SchemaRef {
    let mut fields = vec![
        Arc::new(crate::block::BlocksColumn::Block.field()),
        Arc::new(Field::new("extrinsic", DataType::UInt32, true)),
    ];
    if let Some((_, value)) = schema.fields().find("value")
        && let DataType::Struct(members) = value.data_type()
    {
        fields.extend(members.iter().filter(|member| member.name() != "call").cloned());
    }
    fields
        .push(Arc::new(crate::block::BlocksColumn::Hash(crate::block::HashColumn::Block).field()));
    fields.push(Arc::new(Field::new("size", DataType::UInt32, false)));
    fields.push(Arc::new(Field::new("encoded", DataType::Binary, false)));
    Arc::new(Schema::new(fields))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[derive(Default)]
    #[expect(
        clippy::disallowed_types,
        reason = "scan threads add to the counts while the test reads them"
    )]
    pub(crate) struct Observations {
        pub starts: core::sync::atomic::AtomicUsize,
        pub rows: core::sync::atomic::AtomicUsize,
        pub completions: core::sync::atomic::AtomicUsize,
    }

    #[clippy::has_significant_drop]
    struct Production(Arc<Observations>);

    impl Drop for Production {
        fn drop(&mut self) {
            let _ = self.0.completions.fetch_add(1, core::sync::atomic::Ordering::SeqCst);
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

    #[test]
    fn empty_relation_absorbs_filters_exactly() {
        let schema = Arc::new(Schema::new(vec![Field::new("block", DataType::UInt32, false)]));
        let provider = Empty::new(schema);
        let filter =
            datafusion::logical_expr::col("block").eq(datafusion::logical_expr::lit(1_u32));
        assert_eq!(
            provider.supports_filters_pushdown(&[&filter]).unwrap(),
            vec![TableProviderFilterPushDown::Exact]
        );
    }
}
