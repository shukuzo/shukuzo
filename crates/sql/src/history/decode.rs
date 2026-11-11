use crate::history::native::exhausted;
use crate::history::{Programs, Typed, compiled};
use crate::{error::external, table};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use core::iter::{Peekable, Zip};
use core::num::NonZeroUsize;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Row;
use shukuzo_store::{StoreError, schema};
use std::sync::Arc;

pub(crate) type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// Whether the vectors that hold no value are decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Emptiness {
    /// Every vector is decoded.
    Kept,
    /// Only the vectors that hold a value are decoded.
    Excluded,
}

/// What the decoders of one input's rows share: the relation they fill and the memory they charge.
pub(crate) struct Decoding<'shape> {
    /// The relation's fields.
    pub fields: &'shape SchemaRef,
    /// The value paths the query selects, where it selects any.
    pub value_paths: Option<&'shape Programs>,
    /// The reservation of the rows a decoder holds while it decodes them.
    pub memory: MemoryReservation,
    /// The reservation of the decoded batches, shared with the scan's output.
    pub decoded: Charge,
    /// The most rows in one batch.
    pub batch_size: NonZeroUsize,
    /// Whether the vectors that hold no value are decoded.
    pub empty: Emptiness,
}

struct Runs {
    rows: Peekable<Zip<std::vec::IntoIter<Row>, std::vec::IntoIter<usize>>>,
    current: Option<Batches>,
    typed: Typed,
    entry: Entry,
    fields: SchemaRef,
    value_paths: Option<Programs>,
    memory: MemoryReservation,
    decoded: Charge,
    batch_size: NonZeroUsize,
    empty: Emptiness,
}

impl Iterator for Runs {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(batch) = self.current.as_mut().and_then(Iterator::next) {
                return Some(batch);
            }
            self.current = None;
            let &(_, index) = self.rows.peek()?;
            let mut group = Vec::new();
            while let Some((row, _)) = self.rows.next_if(|(_, run)| *run == index) {
                group.push(row);
            }
            let Some(run) = self.typed.runs.get(index) else {
                unreachable!("a run index comes from a position in the runs")
            };
            let typed = Typed {
                metadata: run.metadata.clone(),
                storage: run.storage.clone(),
                extrinsics: run.extrinsics.clone(),
                prefix: self.typed.prefix.clone(),
                columns: self.typed.columns.clone(),
                runs: Arc::from([]),
            };
            let next = batches(
                group,
                &self.entry,
                Some(&typed),
                Decoding {
                    fields: &self.fields,
                    value_paths: self.value_paths.as_ref(),
                    memory: self.memory.new_empty(),
                    decoded: self.decoded.split(0),
                    batch_size: self.batch_size,
                    empty: self.empty,
                },
            );
            match next {
                Ok(next) => self.current = Some(next),
                Err(error) => return Some(Err(error)),
            }
        }
    }
}

struct Stored {
    batches: Option<schema::Batches>,
    memory: MemoryReservation,
    charge: Charge,
    fields: SchemaRef,
    exclude_empty: bool,
}

impl Stored {
    fn present(
        memory: &MemoryReservation,
        fields: &SchemaRef,
        mut batch: RecordBatch,
    ) -> Result<RecordBatch> {
        let index = batch.schema().index_of("index")?;
        let bytes = batch.get_array_memory_size().checked_mul(2);
        let Some(bytes) = bytes else { return Err(exhausted("vector selection overflow")) };
        memory.try_resize(bytes)?;
        let present = arrow::compute::is_not_null(batch.column(index))?;
        if fields.index_of("index").is_err() {
            let _ = batch.remove_column(index);
        }
        Ok(arrow::compute::filter_record_batch(&batch, &present)?)
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batches) = &mut self.batches else { return Ok(None) };
        let Some(mut batch) = batches.read(&mut self.charge).map_err(external("history"))? else {
            self.batches = None;
            return Ok(None);
        };
        if self.exclude_empty {
            batch = Self::present(&self.memory, &self.fields, batch)?;
        }
        view(batch, &self.fields, &mut self.charge).map(Some)
    }
}

impl Iterator for Stored {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

struct Bodies {
    batches: Option<schema::ExtrinsicBatches>,
    current: Option<RecordBatch>,
    offset: usize,
    charge: Charge,
    fields: SchemaRef,
    batch_size: NonZeroUsize,
}

impl Bodies {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if let Some(batch) = &self.current
                && let Some(slice) = slice(batch, &mut self.offset, self.batch_size)
            {
                return Ok(Some(slice));
            }
            self.current = None;
            let Some(batches) = &mut self.batches else { return Ok(None) };
            let Some(batch) = batches.read(&mut self.charge).map_err(external("history"))? else {
                self.batches = None;
                return Ok(None);
            };
            self.current = Some(view(batch, &self.fields, &mut self.charge)?);
            self.offset = 0;
        }
    }
}

impl Iterator for Bodies {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

struct Whole {
    batch: Option<RecordBatch>,
    offset: usize,
    batch_size: NonZeroUsize,
}

impl Iterator for Whole {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(batch) = &self.batch
            && let Some(rows) = slice(batch, &mut self.offset, self.batch_size)
        {
            return Some(Ok(rows));
        }
        self.batch = None;
        None
    }
}

fn slice(batch: &RecordBatch, offset: &mut usize, batch_size: NonZeroUsize) -> Option<RecordBatch> {
    let length = (batch.num_rows() - *offset).min(batch_size.get());
    if length == 0 {
        return None;
    }
    let rows = batch.slice(*offset, length);
    *offset += length;
    Some(rows)
}

fn after_range(block: u32) -> DataFusionError {
    DataFusionError::Internal(format!("history row of block {block} after its range"))
}

fn value_selection(
    value_paths: Option<&Programs>,
    typed: Option<&Typed>,
) -> Result<Option<Arc<schema::Selected>>> {
    // reason: a value selection compiles only for a typed input; without either side there is none.
    value_paths.zip(typed).map(|(programs, typed)| compiled(programs, &typed.metadata)).transpose()
}

pub(crate) fn batches(
    rows: Vec<Row>,
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: Decoding<'_>,
) -> Result<Batches> {
    if let Some(typed) = typed.filter(|typed| !typed.runs.is_empty()) {
        let Decoding { fields, value_paths, memory, decoded, batch_size, empty } = decoding;
        let mut runs = Vec::with_capacity(rows.len());
        for row in &rows {
            // reason: the range's first run types a retained value written before the range.
            let found = typed.runs.iter().position(|run| row.block <= *run.blocks.end());
            let Some(run) = found else { return Err(after_range(row.block)) };
            runs.push(run);
        }
        // reason: `runs` holds one run for each row, pushed by the loop above.
        let rows = rows.into_iter().zip(runs).peekable();
        return Ok(Box::new(Runs {
            rows,
            current: None,
            typed: typed.clone(),
            entry: entry.clone(),
            fields: Arc::clone(fields),
            value_paths: value_paths.cloned(),
            memory,
            decoded,
            batch_size,
            empty,
        }));
    }
    if let Some(typed) = typed
        && let Some(storage) = typed.storage.as_ref()
    {
        return stored(rows, entry, typed, storage, decoding);
    }
    imported(&rows, entry, typed, decoding)
}

fn stored(
    rows: Vec<Row>,
    entry: &Entry,
    typed: &Typed,
    storage: &Arc<schema::Storage>,
    decoding: Decoding<'_>,
) -> Result<Batches> {
    let Decoding { fields, value_paths, memory, decoded, batch_size, empty } = decoding;
    let exclude_empty = empty == Emptiness::Excluded;
    // reason: excluding absent vectors needs index even when the query omits it.
    let index = if exclude_empty { Some(storage.fields().index_of("index")?) } else { None };
    let columns: Option<Arc<[usize]>> = match (typed.columns.as_ref(), index) {
        (Some(columns), Some(index)) if !columns.contains(&index) => {
            Some(columns.iter().copied().chain([index]).collect())
        }
        (columns, _) => columns.cloned(),
    };
    if columns.as_ref().is_some_and(|columns| columns.is_empty()) {
        let count = storage.count_native_rows(&rows).map_err(external("history"))?;
        return Ok(counted(count, Arc::clone(fields), batch_size));
    }
    let mut charge = decoded;
    let batches = storage
        .decode_rows(
            rows,
            entry,
            columns,
            value_selection(value_paths, Some(typed))?,
            Some(batch_size),
            charge.split(0),
        )
        .map_err(external("history"))?;
    Ok(Box::new(Stored {
        batches: Some(batches),
        memory,
        charge,
        fields: Arc::clone(fields),
        exclude_empty,
    }))
}

fn imported(
    rows: &[Row],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: Decoding<'_>,
) -> Result<Batches> {
    let Decoding { fields, value_paths, memory: _, decoded, batch_size, empty } = decoding;
    let exclude_empty = empty == Emptiness::Excluded;
    let columns = typed.and_then(|typed| typed.columns.as_ref());
    let mode = if exclude_empty {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    if columns.is_some_and(|columns| columns.is_empty()) {
        let count = shukuzo_store::import::count(entry, rows, mode).map_err(external("history"))?;
        return Ok(counted(count, Arc::clone(fields), batch_size));
    }
    let mut raw = decoded;
    let bytes = shukuzo_store::import::batch_bytes(entry, rows).map_err(external("history"))?;
    raw.grow(bytes).map_err(StoreError::from).map_err(external("history"))?;
    let keys = if typed.is_none() {
        shukuzo_store::import::Keys::Complete
    } else {
        shukuzo_store::import::Keys::Suffix
    };
    let batch =
        shukuzo_store::import::batch(entry, rows, keys, mode).map_err(external("history"))?;
    if let Some(extrinsics) = typed.and_then(|typed| typed.extrinsics.as_ref()) {
        let charge = raw.split(0);
        let batches = schema::decode_extrinsics_selected(
            batch,
            extrinsics,
            columns.cloned(),
            value_selection(value_paths, typed)?,
            raw,
        )
        .map_err(external("history"))?;
        return Ok(Box::new(Bodies {
            batches: Some(batches),
            current: None,
            offset: 0,
            charge,
            fields: Arc::clone(fields),
            batch_size,
        }));
    }
    let batch = view(batch, fields, &mut raw)?;
    Ok(Box::new(Whole { batch: Some(batch), offset: 0, batch_size }))
}

fn counted(count: usize, fields: SchemaRef, batch_size: NonZeroUsize) -> Batches {
    Box::new((0..count).step_by(batch_size.get()).map(move |offset| {
        RecordBatch::try_new_with_options(
            Arc::clone(&fields),
            Vec::new(),
            &arrow::array::RecordBatchOptions::new()
                .with_row_count(Some((count - offset).min(batch_size.get()))),
        )
        .map_err(DataFusionError::from)
    }))
}

fn view(batch: RecordBatch, fields: &SchemaRef, charge: &mut Charge) -> Result<RecordBatch> {
    let mut converted: usize = 0;
    for column in batch.columns() {
        let bytes = schema::view_bytes(column.as_ref()).map_err(external("history"))?;
        let total = converted.checked_add(bytes);
        let Some(total) = total else { return Err(exhausted("history view overflow")) };
        converted = total;
    }
    charge.grow(converted).map_err(StoreError::from).map_err(external("history"))?;
    let view = table::view(&batch, fields)?;
    drop(batch);
    let bytes = table::batch_bytes(&view);
    charge.resize(bytes).map_err(StoreError::from).map_err(external("history"))?;
    schema::output::owned(view, charge.split(bytes)).map_err(external("history"))
}
