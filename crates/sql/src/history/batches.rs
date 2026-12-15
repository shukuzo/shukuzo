use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{RecordBatch, RecordBatchOptions};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use shukuzo_core::memory::Charge;
use shukuzo_store::file::{Row, Storage, Version};
use shukuzo_store::import::Direction;

use crate::history::decode::{self, Emptiness};
use crate::history::native::{self, Counters};
use crate::history::{self, HistoryTable, Input, Read, Scan};

struct Projection {
    source: Arc<HistoryTable>,
    context: Arc<TaskContext>,
    scan: Option<Scan>,
    counters: Option<Counters>,
    output: Charge,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
    batch_size: NonZeroUsize,
    remaining: Option<usize>,
    reverse: Direction,
    next_input: usize,
    rows: Option<native::Source>,
    /// The input whose key the rows read so far do not hold, where its entry declares the value
    /// of an absent key.
    absent: Option<usize>,
    decoder: Option<decode::Batches>,
    errors: Option<crate::errors::Errors>,
}

/// `batch` as rows that no block wrote and no trie node holds: `block` and `hashed` are null.
fn unwritten(batch: RecordBatch) -> Result<RecordBatch> {
    let (schema, mut columns, rows) = batch.into_parts();
    // reason: a batch holds one column for each field of its schema.
    for (column, field) in columns.iter_mut().zip(schema.fields()) {
        if matches!(field.name().as_str(), "block" | "hashed") {
            *column = arrow::array::new_null_array(field.data_type(), rows);
        }
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    Ok(RecordBatch::try_new_with_options(schema, columns, &options)?)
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

    /// The declared value of input `index`'s key, which the state does not hold, as its one row.
    fn defaulted(&mut self, index: usize, bound: NonZeroUsize) -> Result<decode::Batches> {
        let source = Arc::clone(&self.source);
        let Some(default) = source.inputs.get(index).and_then(Input::default) else {
            unreachable!("a default is owed by the input that declares it")
        };
        let batches = self.decoded(index, &[default], bound)?;
        Ok(Box::new(batches.map(|batch| batch.and_then(unwritten))))
    }

    fn decoded(
        &mut self,
        index: usize,
        versions: &[Version<'_>],
        bound: NonZeroUsize,
    ) -> Result<decode::Batches> {
        let Some(input) = self.source.inputs.get(index) else {
            unreachable!("native rows are tagged with an input of the source")
        };
        let (entry, empty, point_block) = match &input.read {
            Read::File {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                view: _,
                blocks: _,
                _allocation: _,
            } => {
                let excluded = self.scan.as_ref().is_some_and(|scan| scan.exclude_empty);
                (entry, if excluded { Emptiness::Excluded } else { Emptiness::Kept }, None)
            }
            Read::Point {
                entry,
                history: _,
                sources: _,
                block,
                prefix: _,
                exact: _,
                provenance: _,
                _inputs: _,
            } => (entry, Emptiness::Kept, Some(*block)),
            Read::Indexed { postings: _, bodies: _, blocks: _ } => {
                unreachable!("indexed rows decode as raw bodies")
            }
        };
        decode::versions(
            versions,
            entry,
            input.typed.as_deref(),
            decode::Decoding {
                fields: &self.source.schema,
                decoded: self.output.split(0),
                batch_size: bound,
                empty,
                ss58: self.source.ss58,
                errors: self.errors.as_mut(),
                point_block,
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
            let admitting = match &self.scan {
                Some(scan) => history::admitting(&scan.pruning)?,
                None => Vec::new(),
            };
            if !history::selected(input, &admitting)? {
                continue;
            }
            let rows = native::rows(
                index,
                input,
                admitting,
                native::Reading {
                    context: &self.context,
                    scan: self.scan.as_ref(),
                    counters: self.counters.clone(),
                    batch_size: bound,
                    active: Arc::clone(&self.active),
                },
            )?;
            self.absent = input.default().map(|_| index);
            return Ok(Some(rows));
        }
    }

    fn file(
        rows: &mut native::FileRows,
        source: &HistoryTable,
        scan: Option<&Scan>,
        bound: NonZeroUsize,
        admit: &mut Charge,
        mut errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<decode::Batches>> {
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
            unreachable!("file rows read files")
        };
        let excluded = scan.is_some_and(|scan| scan.exclude_empty);
        let empty = if excluded { Emptiness::Excluded } else { Emptiness::Kept };
        let limit = shukuzo_store::schema::batch_rows(&source.schema);
        let limit = NonZeroUsize::new(limit).expect("a file decodes a nonempty window");
        rows.visit(bound.min(limit), |versions| {
            decode::versions(
                versions,
                entry,
                input.typed.as_deref(),
                decode::Decoding {
                    fields: &source.schema,
                    decoded: admit.split(0),
                    batch_size: bound,
                    empty,
                    ss58: source.ss58,
                    errors: errors.as_deref_mut(),
                    point_block: None,
                },
            )
            .map(Some)
        })
    }

    /// The decoded bodies of the next extrinsics `rows` name, or their count where the scan
    /// decodes no column; none once they have ended.
    fn indexed(
        rows: &mut native::IndexedRows,
        source: &HistoryTable,
        bound: NonZeroUsize,
        admit: &mut Charge,
        errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<decode::Batches>> {
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the postings index a source input")
        };
        let typed = input.typed.as_deref();
        if typed
            .is_some_and(|typed| typed.columns.as_ref().is_some_and(|columns| columns.is_empty()))
        {
            let count = rows.count(bound);
            return Ok(count.map(|count| decode::counted(count, Arc::clone(&source.schema), bound)));
        }
        let mut raw = admit.split(0);
        let Some(batch) = rows.bodies(bound, &mut raw)? else { return Ok(None) };
        let mut decoding = decode::Decoding {
            fields: &source.schema,
            decoded: admit.split(0),
            batch_size: bound,
            empty: Emptiness::Kept,
            ss58: source.ss58,
            errors,
            point_block: None,
        };
        decode::bodies(batch, raw, typed, &mut decoding).map(Some)
    }

    /// Opens the decoder of the next rows that were read whole, or of the declared value of the
    /// key they did not hold; false where no such rows are being read or they have ended.
    fn owned(&mut self, bound: NonZeroUsize) -> Result<bool> {
        let Some(native::Source::Owned(rows)) = &mut self.rows else { return Ok(false) };
        if let Some(next) = rows.next() {
            let (index, native) = next?;
            let versions: core::result::Result<Vec<_>, _> =
                native.iter().map(Row::version).collect();
            let versions = versions.map_err(crate::error::external("history"))?;
            self.absent = None;
            self.decoder = Some(self.decoded(index, &versions, bound)?);
            return Ok(true);
        }
        let Some(index) = self.absent.take() else { return Ok(false) };
        self.decoder = Some(self.defaulted(index, bound)?);
        Ok(true)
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
            if self.owned(bound)? {
                continue;
            }
            match &mut self.rows {
                Some(native::Source::File(rows))
                    if rows.countable() && self.source.schema.fields().is_empty() =>
                {
                    if let Some(count) = rows.count_versions(bound)? {
                        self.decoder =
                            Some(decode::counted(count, Arc::clone(&self.source.schema), bound));
                        continue;
                    }
                }
                Some(native::Source::File(rows)) => {
                    let scan = self.scan.as_ref();
                    if let Some(batches) = Self::file(
                        rows,
                        &self.source,
                        scan,
                        bound,
                        &mut self.output,
                        self.errors.as_mut(),
                    )? {
                        self.decoder = Some(batches);
                        continue;
                    }
                }
                Some(native::Source::Indexed(rows)) => {
                    if let Some(batches) = Self::indexed(
                        rows,
                        &self.source,
                        bound,
                        &mut self.output,
                        self.errors.as_mut(),
                    )? {
                        self.decoder = Some(batches);
                        continue;
                    }
                }
                Some(native::Source::Owned(_)) | None => {}
            }
            self.rows = None;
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
    counters: Option<Counters>,
    mut output: Charge,
    active: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send> {
    let configured = NonZeroUsize::new(context.session_config().batch_size());
    let Some(batch_size) = configured else { return Err(empty_batch_size()) };
    let remaining = scan.as_ref().and_then(|scan| scan.fetch);
    let reverse = scan.as_ref().map(|scan| scan.reverse).unwrap_or(Direction::Forward);
    let errors = source.view.as_ref().map(|view| {
        crate::errors::Errors::new(
            view.clone(),
            source.ss58,
            crate::errors::ResolutionPoint::Execution,
            output.split(0),
        )
    });
    Ok(Projection {
        source,
        context,
        scan,
        counters,
        output,
        active,
        batch_size,
        remaining,
        reverse,
        next_input: 0,
        rows: None,
        absent: None,
        decoder: None,
        errors,
    })
}
