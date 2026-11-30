use crate::history::decode::Emptiness;
use crate::history::native::Counters;
use crate::history::{HistoryTable, Read, Scan, admitting, decode, latest, native, selected};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use shukuzo_core::memory::Charge;
use shukuzo_store::file::{Row, Storage};
use shukuzo_store::import::Direction;
use std::sync::Arc;

struct Projection {
    source: Arc<HistoryTable>,
    context: Arc<TaskContext>,
    scan: Option<Scan>,
    blocks: Option<RangeInclusive<u32>>,
    counters: Option<Counters>,
    output: Charge,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
    batch_size: NonZeroUsize,
    remaining: Option<usize>,
    fields: SchemaRef,
    reverse: Direction,
    next_input: usize,
    latest: bool,
    rows: Option<native::Source>,
    decoder: Option<decode::Batches>,
    memory: MemoryReservation,
}

impl Projection {
    fn limited(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        let rows = batch.num_rows();
        if rows == 0 {
            return None;
        }
        let count = match &mut self.remaining {
            Some(remaining) => {
                let count = (*remaining).min(rows);
                *remaining -= count;
                count
            }
            None => rows,
        };
        Some(if count == rows { batch } else { batch.slice(0, count) })
    }

    fn decoded(
        &mut self,
        index: usize,
        native: Vec<Row>,
        bound: NonZeroUsize,
    ) -> Result<decode::Batches> {
        let Some(input) = self.source.inputs.get(index) else {
            unreachable!("native rows are tagged with an input of the source")
        };
        let typed = &input.typed;
        let (entry, empty) = match &input.read {
            Read::File {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                view: _,
                blocks: _,
                _allocation: _,
            } => {
                let excluded = self.scan.as_ref().is_some_and(|scan| scan.exclude_empty);
                (entry, if excluded { Emptiness::Excluded } else { Emptiness::Kept })
            }
            Read::Point {
                entry,
                history: _,
                sources: _,
                block: _,
                prefix: _,
                exact: _,
                provenance: _,
                _inputs: _,
            }
            | Read::Latest {
                entry,
                history: _,
                blocks: _,
                sources: _,
                absent: _,
                _allocation: _,
            } => (entry, Emptiness::Kept),
        };
        decode::batches(
            native,
            entry,
            typed.as_ref(),
            decode::Decoding {
                fields: &self.fields,
                value_paths: self.source.selection.as_ref().map(|selection| &selection.programs),
                memory: self.memory.new_empty(),
                decoded: self.output.split(0),
                batch_size: bound,
                empty,
            },
        )
    }

    fn next_native(&mut self, bound: NonZeroUsize) -> Result<Option<native::Source>> {
        loop {
            let count = self.source.inputs.len();
            if self.next_input >= count {
                return Ok(None);
            }
            let index = if self.reverse == Direction::Reverse {
                count - self.next_input - 1
            } else {
                self.next_input
            };
            self.next_input += 1;
            let Some(input) = self.source.inputs.get(index) else {
                unreachable!("the index is below the input count")
            };
            if let Some(span) = &self.blocks
                && let Some(blocks) = input.blocks()
                && (span.end() < blocks.start() || blocks.end() < span.start())
            {
                continue;
            }
            let admitting = match &self.scan {
                Some(scan) => admitting(&scan.pruning)?,
                None => Vec::new(),
            };
            if !selected(input, &admitting)? {
                continue;
            }
            let rows = native::rows(
                index,
                input,
                admitting,
                self.blocks.clone(),
                native::Reading {
                    context: &self.context,
                    scan: self.scan.as_ref(),
                    counters: self.counters.clone(),
                    batch_size: bound,
                    active: Arc::clone(&self.active),
                },
            )?;
            return Ok(Some(rows));
        }
    }

    fn borrowed(
        rows: &mut native::FileRows,
        source: &HistoryTable,
        fields: &SchemaRef,
        bound: NonZeroUsize,
        output: &mut Charge,
    ) -> Result<Option<RecordBatch>> {
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the cursor indexes a source input")
        };
        let Read::File {
            kind: Storage::Changes(entry) | Storage::Snapshot(entry),
            view: _,
            blocks: _,
            _allocation: _,
        } = &input.read
        else {
            unreachable!("borrowed rows read storage files")
        };
        let Some(typed) = &input.typed else { unreachable!("borrowed rows are typed") };
        let limit = shukuzo_store::schema::batch_rows(fields);
        let limit = NonZeroUsize::new(limit).expect("storage decodes a nonempty window");
        rows.visit(bound.min(limit), |rows| {
            decode::versions(
                rows,
                entry,
                typed,
                fields,
                source.selection.as_ref().map(|selection| &selection.programs),
                output.split(0),
            )
        })
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if !(self.active)() {
                return Ok(None);
            }
            let bound = match self.remaining {
                Some(remaining) => {
                    let Some(remaining) = NonZeroUsize::new(remaining) else { return Ok(None) };
                    self.batch_size.min(remaining)
                }
                None => self.batch_size,
            };
            if let Some(batch) = self.decoder.as_mut().and_then(Iterator::next) {
                if let Some(batch) = self.limited(batch?) {
                    return Ok(Some(batch));
                }
                continue;
            }
            self.decoder = None;
            match &mut self.rows {
                Some(native::Source::Owned(rows)) => {
                    if let Some(next) = rows.next() {
                        let (index, native) = next?;
                        self.decoder = Some(self.decoded(index, native, bound)?);
                        continue;
                    }
                }
                Some(native::Source::Borrowed(rows)) if self.fields.fields().is_empty() => {
                    if let Some(count) = rows.count_versions(bound)? {
                        self.decoder =
                            Some(decode::counted(count, Arc::clone(&self.fields), bound));
                        continue;
                    }
                }
                Some(native::Source::Borrowed(rows)) => {
                    if let Some(batch) =
                        Self::borrowed(rows, &self.source, &self.fields, bound, &mut self.output)?
                    {
                        return Ok(self.limited(batch));
                    }
                }
                None => {}
            }
            self.rows = None;
            if self.latest {
                self.latest = false;
                self.next_input = self.source.inputs.len();
                self.rows = Some(native::Source::Owned(latest::rows(
                    Arc::clone(&self.source),
                    &self.context,
                    bound,
                    self.counters.clone(),
                    Arc::clone(&self.active),
                )?));
                continue;
            }
            self.rows = self.next_native(bound)?;
            if self.rows.is_none() {
                return Ok(None);
            }
        }
    }
}

impl Iterator for Projection {
    type Item = Result<RecordBatch>;

    fn next(&mut self) -> Option<Self::Item> {
        self.advance().transpose()
    }
}

fn empty_batch_size() -> DataFusionError {
    DataFusionError::Configuration(String::from("datafusion.execution.batch_size must be positive"))
}

pub(crate) fn batches(
    source: Arc<HistoryTable>,
    context: Arc<TaskContext>,
    scan: Option<Scan>,
    blocks: Option<RangeInclusive<u32>>,
    counters: Option<Counters>,
    output: Charge,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send> {
    let configured = NonZeroUsize::new(context.session_config().batch_size());
    let Some(batch_size) = configured else { return Err(empty_batch_size()) };
    let remaining = scan.as_ref().and_then(|scan| scan.fetch);
    let fields = match &scan {
        Some(scan) => {
            let schema = match &scan.outcomes {
                Some(outcomes) => outcomes.body(),
                None => scan.properties.eq_properties.schema(),
            };
            Arc::clone(schema)
        }
        None => Arc::clone(&source.schema),
    };
    let reverse = scan.as_ref().map(|scan| scan.reverse).unwrap_or(Direction::Forward);
    let latest = source.inputs.iter().any(|input| {
        matches!(
            input.read,
            Read::Latest { history: _, entry: _, blocks: _, sources: _, absent: _, _allocation: _ }
        )
    });
    let memory = MemoryConsumer::new("history mapping").register(context.memory_pool());
    Ok(Projection {
        source,
        context,
        scan,
        blocks,
        counters,
        output,
        active,
        batch_size,
        remaining,
        fields,
        reverse,
        next_input: 0,
        latest,
        rows: None,
        decoder: None,
        memory,
    })
}
