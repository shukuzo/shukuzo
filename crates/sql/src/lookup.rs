use crate::error::external;
use crate::session::control::{self, StatementControl};
use crate::table::Reserved;
use crate::tables::Statement;
use crate::{arguments, history};
use arrow::array::{Array as _, ArrayRef, RecordBatch};
use arrow::datatypes::{Field, SchemaRef};
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result, ScalarValue};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_plan::SendableRecordBatchStream;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::memory::{Charge, MemoryError};
use shukuzo_core::merkle::Entry;
use shukuzo_store::import::{History, Index, Occurrence, keys_after};
use shukuzo_store::{Store, StoreError, file};
use std::collections::BTreeSet;
use std::sync::Arc;
use tokio::runtime::Handle;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub(crate) struct Prepared {
    index: Index,
    occurrence: Occurrence,
    seeks: Vec<Seek>,
    charge: Charge,
}

struct Seek {
    blocks: RangeInclusive<u32>,
    prefixes: [Option<Vec<u8>>; 2],
}

const _: () = assert!(
    size_of::<Seek>()
        <= size_of::<RangeInclusive<u32>>()
            + size_of::<[Option<Vec<u8>>; 2]>()
            + size_of::<usize>(),
    "a seek holds one interval and each side's optional prefix",
);

impl Prepared {
    pub(crate) fn new(
        statement: &Statement,
        entry: Entry,
        occurrence: Occurrence,
        value: &ScalarValue,
        blocks: RangeInclusive<u32>,
    ) -> Result<Self> {
        let history = statement.captured();
        let query = history::query_for(&statement.pool, "lookup preparation")?;
        let mut charge = query.charge(size_of::<Self>()).map_err(memory)?;
        let mut seeks = Vec::new();
        let mut next = Some(*blocks.start());
        for (span, indexed) in history.lookup_runs(&entry, blocks.clone()) {
            let first = *span.start();
            if next != Some(first) || !indexed {
                return Err(unindexed(statement, &entry, next.unwrap_or(first))?);
            }
            let (boundary, prefixes) =
                encode(&history, &entry, occurrence, value, first, &mut charge)?;
            if boundary {
                keep(&mut seeks, first..=first, prefixes, &mut charge)?;
                if first < *span.end() {
                    let first = first + 1;
                    let (_, interior) =
                        encode(&history, &entry, occurrence, value, first, &mut charge)?;
                    keep(&mut seeks, first..=*span.end(), interior, &mut charge)?;
                }
            } else {
                keep(&mut seeks, span.clone(), prefixes, &mut charge)?;
            }
            next = span.end().checked_add(1);
        }
        if let Some(first) = next.filter(|first| first <= blocks.end()) {
            return Err(unindexed(statement, &entry, first)?);
        }
        let mut prefixes = Vec::new();
        charge.reserve(&mut prefixes, 2 * seeks.len()).map_err(memory)?;
        prefixes.extend(seeks.iter().flat_map(Seek::queries).map(|(_, prefix)| prefix));
        let keys_from = history.first().map(keys_after);
        let index = statement
            .tables
            .store
            .prepare_lookup(history, entry, occurrence, blocks, &prefixes, &query, &|| {
                statement.control.authority().check().is_ok()
            })
            .map_err(|error| refused(error, occurrence, keys_from))?;
        Ok(Self { index, occurrence, seeks, charge })
    }

    pub(crate) fn entry(&self) -> &Entry {
        self.index.entry()
    }

    /// Visits matching candidates using the pinned catalogue, releasing each row with its charge.
    pub(crate) fn visit(
        &self,
        active: &dyn Fn() -> bool,
        mut row: impl FnMut(file::Row, &[u8], &mut Charge) -> Result<bool>,
    ) -> Result<bool> {
        let mut scan = empty_charge(&self.charge)?;
        let mut output = empty_charge(&self.charge)?;
        for (blocks, prefix) in self.seeks.iter().flat_map(Seek::queries) {
            let mut rows = self
                .index
                .rows_in(self.occurrence, blocks, prefix, usize::MAX, &mut scan, active)
                .map_err(external("lookup"))?;
            while let Some(found) = rows.next_charged() {
                let (found, _reserved) = found.map_err(external("lookup"))?;
                if !row(found, prefix, &mut output)? {
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    /// Groups a bounded set of matched identities by block while keeping the native cursor open.
    pub(crate) fn grouped<Identity: Ord>(
        &self,
        limit: usize,
        active: &dyn Fn() -> bool,
        mut locate: impl FnMut(&file::Row, &[u8]) -> Result<(u32, Identity)>,
        mut emit: impl FnMut(u32, &[(u32, Identity)], &mut Charge) -> Result<bool>,
    ) -> Result<()> {
        let mut allocation = empty_charge(&self.charge)?;
        let mut pending = Vec::new();
        allocation.reserve(&mut pending, limit).map_err(memory)?;
        let complete = self.visit(active, |row, prefix, charge| {
            pending.push(locate(&row, prefix)?);
            if pending.len() == limit { groups(&mut pending, charge, &mut emit) } else { Ok(true) }
        })?;
        if complete {
            let _ = groups(&mut pending, &mut allocation, &mut emit)?;
        }
        Ok(())
    }
}

impl Seek {
    fn queries(&self) -> impl Iterator<Item = (RangeInclusive<u32>, &[u8])> {
        self.prefixes.iter().flatten().map(|prefix| (self.blocks.clone(), prefix.as_slice()))
    }
}

fn groups<Identity: Ord>(
    pending: &mut Vec<(u32, Identity)>,
    charge: &mut Charge,
    emit: &mut impl FnMut(u32, &[(u32, Identity)], &mut Charge) -> Result<bool>,
) -> Result<bool> {
    pending.sort_unstable();
    pending.dedup();
    for group in pending.chunk_by(|left, right| left.0 == right.0) {
        let block = group.first().expect("chunk_by yields nonempty chunks").0;
        if !emit(block, group, charge)? {
            return Ok(false);
        }
    }
    pending.clear();
    Ok(true)
}

/// The entry and unframed occurrence suffix from one matched canonical term.
pub(crate) fn source<'row>(row: &'row file::Row, prefix: &[u8]) -> Result<(Entry, &'row [u8])> {
    let Some(mut input) = row.key().strip_prefix(prefix) else { return Err(invalid_source()) };
    let entry = Entry::decode(&mut input).map_err(external("lookup source"))?;
    let length = Compact::<u32>::decode(&mut input).map_err(external("lookup source"))?.0;
    if usize::try_from(length) != Ok(input.len()) {
        return Err(invalid_source());
    }
    Ok((entry, input))
}

fn invalid_source() -> DataFusionError {
    external("lookup")(StoreError::UnexpectedKey)
}

fn empty_charge(charge: &Charge) -> Result<Charge> {
    charge
        .budget()
        .ok_or(StoreError::MissingAdmission)
        .and_then(|budget| budget.charge(0).map_err(StoreError::from))
        .map_err(external("lookup"))
}

fn encode(
    history: &History,
    entry: &Entry,
    occurrence: Occurrence,
    value: &ScalarValue,
    block: u32,
    charge: &mut Charge,
) -> Result<(bool, [Option<Vec<u8>>; 2])> {
    let mut scratch = charge.split(0);
    let encoding = history
        .lookup_encoding(entry, occurrence, block, &mut scratch)
        .map_err(external("lookup"))?;
    let field = encoding.field();
    let typed = literal(value, field, &mut scratch)
        .map_err(|error| error.context(format!("invalid lookup value at block {block}")))?;
    let prefixes = encoding.prefixes(typed.as_ref(), 0, charge).map_err(external("lookup"))?;
    if prefixes[1].is_none() {
        return Err(DataFusionError::Plan(format!(
            "lookup value cannot be represented at block {block}"
        )));
    }
    Ok((encoding.is_boundary(), prefixes))
}

pub(crate) fn literal(value: &ScalarValue, field: &Field, charge: &mut Charge) -> Result<ArrayRef> {
    if value.is_null() {
        return Err(DataFusionError::Plan(String::from("a lookup value must be non-null")));
    }
    charge.grow(4 * value.size() + 4 * size_of::<ScalarValue>()).map_err(memory)?;
    let array = if let Some(Some(text)) = value.try_as_str()
        && field.metadata().contains_key(shukuzo_core::schema::ACCOUNT)
    {
        let account = crate::ss58::account(text, 0)?;
        let bytes = Vec::from(AsRef::<[u8]>::as_ref(&account));
        ScalarValue::FixedSizeBinary(32, Some(bytes)).to_array()?
    } else {
        arguments::array(value, field)?
    };
    if array.is_null(0) {
        return Err(DataFusionError::Plan(String::from("a lookup value must be representable")));
    }
    Ok(array)
}

fn keep(
    seeks: &mut Vec<Seek>,
    blocks: RangeInclusive<u32>,
    prefixes: [Option<Vec<u8>>; 2],
    charge: &mut Charge,
) -> Result<()> {
    if seeks.len() == seeks.capacity() {
        charge.reserve(seeks, seeks.capacity().max(1)).map_err(memory)?;
    }
    seeks.push(Seek { blocks, prefixes });
    Ok(())
}

/// The store's refusal of a lookup; Keys below the first block whose parent state the store types
/// name the block a lookup can start at.
fn refused(error: StoreError, occurrence: Occurrence, keys_from: Option<u32>) -> DataFusionError {
    match (&error, keys_from) {
        (StoreError::MissingParentState { block }, Some(start))
            if occurrence == Occurrence::Keys && *block < start =>
        {
            DataFusionError::Plan(format!(
                "keys at block {block} have no typed parent state; lookup can start at block {start}"
            ))
        }
        _ => external("lookup")(error),
    }
}

fn unindexed(statement: &Statement, entry: &Entry, block: u32) -> Result<DataFusionError> {
    let preparation = statement.preparation()?;
    let store = &statement.tables.store;
    let query = history::query(&statement.pool)?;
    let selected = BTreeSet::from([entry.clone()]);
    let runs = preparation
        .typed(block..=preparation.head().header().number)
        .map_err(external("lookup"))?;
    let mut start = None;
    for (run, state, context) in runs {
        let Some(metadata) = preparation.metadata(state, context).map_err(external("lookup"))?
        else {
            start = None;
            continue;
        };
        if is_indexed(store, &metadata, &selected, &query)? {
            if start.is_none() {
                start = Some(*run.start());
            }
        } else {
            start = None;
        }
    }
    Ok(DataFusionError::Plan(match start {
        Some(start) => {
            format!("{entry:?} is not indexed at block {block}; lookup can start at block {start}")
        }
        None => format!(
            "{entry:?} is not indexed at block {block}; no indexed interval extends through the session block"
        ),
    }))
}

pub(crate) fn is_indexed(
    store: &Store,
    metadata: &shukuzo_store::runtime::Metadata,
    selected: &BTreeSet<Entry>,
    query: &Arc<shukuzo_core::memory::Budget>,
) -> Result<bool> {
    let (indices, _charge) =
        store.indices(metadata, Some(selected), Some(query)).map_err(external("lookup"))?;
    Ok(indices.iter().next().is_some())
}

/// Runs a borrowed candidate cursor with a bounded channel of reservation-owned Arrow results.
pub(crate) fn stream(
    name: &'static str,
    schema: SchemaRef,
    context: &TaskContext,
    produce: impl FnOnce(&dyn Fn() -> bool, &mut dyn FnMut(RecordBatch) -> Result<bool>) -> Result<()>
    + Send
    + 'static,
) -> SendableRecordBatchStream {
    let reservation = MemoryConsumer::new(name).register(context.memory_pool());
    stream_batches(schema, context, produce, move |batch| {
        let bytes = batch.get_array_memory_size();
        reservation.try_grow(bytes)?;
        shukuzo_store::schema::output::owned(batch, Reserved::new(reservation.split(bytes)))
            .map_err(external("lookup results"))
    })
}

/// Streams batches which carry the reservation for their buffers.
pub(crate) fn stream_published(
    schema: SchemaRef,
    context: &TaskContext,
    produce: impl FnOnce(&dyn Fn() -> bool, &mut dyn FnMut(RecordBatch) -> Result<bool>) -> Result<()>
    + Send
    + 'static,
) -> SendableRecordBatchStream {
    stream_batches(schema, context, produce, Ok)
}

fn stream_batches(
    schema: SchemaRef,
    context: &TaskContext,
    produce: impl FnOnce(&dyn Fn() -> bool, &mut dyn FnMut(RecordBatch) -> Result<bool>) -> Result<()>
    + Send
    + 'static,
    mut admit: impl FnMut(RecordBatch) -> Result<RecordBatch> + Send + 'static,
) -> SendableRecordBatchStream {
    let mut output =
        datafusion::physical_plan::stream::RecordBatchReceiverStream::builder(schema, 1);
    let sender = output.tx();
    let authority = context.session_config().get_extension::<StatementControl>();
    let reads = context.session_config().get_extension::<Semaphore>();
    let runtime = Handle::current();
    output.spawn_blocking(move || {
        let mut permit = read_permit(reads.as_ref(), &runtime);
        produce(
            &|| {
                !sender.is_closed()
                    && authority.as_ref().is_none_or(|control| control.check().is_ok())
            },
            &mut |batch| {
                drop(permit.take());
                let sent = send(batch, &sender, &mut admit);
                if matches!(sent, Ok(true)) {
                    permit = read_permit(reads.as_ref(), &runtime);
                }
                sent
            },
        )
    });
    output.build()
}

fn read_permit(reads: Option<&Arc<Semaphore>>, runtime: &Handle) -> Option<OwnedSemaphorePermit> {
    reads.map(|reads| runtime.block_on(control::owned_permit(reads)))
}

fn send(
    batch: RecordBatch,
    output: &tokio::sync::mpsc::Sender<Result<RecordBatch>>,
    admit: &mut impl FnMut(RecordBatch) -> Result<RecordBatch>,
) -> Result<bool> {
    if output.is_closed() {
        return Ok(false);
    }
    Ok(output.blocking_send(Ok(admit(batch)?)).is_ok())
}

pub(crate) fn memory(error: MemoryError) -> DataFusionError {
    external("lookup")(StoreError::from(error))
}
