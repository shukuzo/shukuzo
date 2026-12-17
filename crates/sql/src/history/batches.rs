use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Row, Storage, Version};
use shukuzo_store::import::{Direction, Occurrence};

use crate::calls::Selected;
use crate::history::native::{self, Counters};
use crate::history::{self, HistoryTable, Read, Scan, decode};

struct Projection {
    source: Arc<HistoryTable>,
    context: Arc<TaskContext>,
    scan: Option<Scan>,
    counters: Option<Counters>,
    output: Charge,
    batch_size: NonZeroUsize,
    reverse: Direction,
    next_input: usize,
    postings: Option<crate::lookup::Prepared>,
    remaining: Option<core::ops::RangeInclusive<u32>>,
    rows: Option<native::Source>,
    decoder: Option<decode::Batches>,
    active: Option<Box<decode::Recipe>>,
    errors: Option<crate::errors::Errors>,
}

/// A single body or indexed extrinsic may fill the fetch on its own.
fn step(input: &history::Input, scan: Option<&Scan>, bound: NonZeroUsize) -> NonZeroUsize {
    if scan.is_none_or(|scan| scan.fetch.is_none()) {
        return bound;
    }
    if matches!(
        input.read,
        Read::Range { kind: Storage::Changes(Entry::Extrinsics), source: _, blocks: _ }
    ) || input.typed.as_deref().is_some_and(|typed| {
        matches!(typed.declared, history::Declared::Bodies { source: _, calls: Some(_) })
    }) {
        NonZeroUsize::MIN
    } else {
        bound
    }
}

impl Projection {
    fn limited(&mut self, batch: RecordBatch) -> RecordBatch {
        let rows = batch.num_rows();
        let count = match self.scan.as_mut().and_then(|scan| scan.fetch.as_mut()) {
            Some(remaining) => {
                let count = (*remaining).min(rows);
                *remaining -= count;
                count
            }
            None => rows,
        };
        if count == rows { batch } else { batch.slice(0, count) }
    }

    fn decoded(
        &mut self,
        index: usize,
        versions: &[Version<'_>],
        bound: NonZeroUsize,
    ) -> Result<decode::Batches> {
        let source = Arc::clone(&self.source);
        let Some(input) = source.inputs.get(index) else {
            unreachable!("native rows are tagged with an input of the source")
        };
        let (entry, point_block) = match &input.read {
            Read::Range {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                source: _,
                blocks: _,
            } => (entry, None),
            Read::Point {
                entry,
                view: _,
                head: _,
                sources: _,
                block,
                blocks: _,
                prefix: _,
                exact: _,
                provenance: _,
                inputs: _,
            } => (entry, Some(*block)),
            Read::Missing { blocks: _ } | Read::Indexed { postings: _, blocks: _ } => {
                unreachable!("body scans do not deliver owned rows")
            }
        };
        decode::versions(versions, entry, input.typed.as_deref(), self.decoding(bound, point_block))
    }

    fn decoding(&mut self, bound: NonZeroUsize, point_block: Option<u32>) -> decode::Decoding<'_> {
        decode::Decoding {
            scan: self.scan.as_ref(),
            active: &mut self.active,
            paths: self.source.selection.as_ref().and_then(|(_, paths, _)| paths.as_deref()),
            fields: &self.source.schema,
            decoded: self.output.split(0),
            batch_size: bound,
            ss58: self.source.ss58,
            errors: self.errors.as_mut(),
            point_block,
            view: self.source.view.as_ref(),
        }
    }

    /// Enter the declaration before checking the coverage the scan is certain to need.
    fn enter(&mut self, source: &HistoryTable, index: usize, bound: NonZeroUsize) -> Result<bool> {
        let input = source.inputs.get(index).expect("the scan selects its inputs");
        let Some(blocks) = input.blocks() else { return Ok(true) };
        let block = match &mut self.postings {
            Some(prepared) => {
                let Some(block) = prepared.block()? else {
                    self.postings = None;
                    return Ok(false);
                };
                block
            }
            None => history::first(self.remaining.as_ref().unwrap_or(blocks), self.reverse),
        };
        if let Some(view) = &source.view
            && let Some(typed) = input.typed.as_deref()
            && let Some(aligned) = typed.aligned.as_deref()
        {
            let body = match &typed.declared {
                history::Declared::Bodies { source: body, calls: _ } => Some(body),
                history::Declared::Storage(_) => None,
            };
            aligned.require(view, block, body, &mut self.output)?;
        }
        if !matches!(
            input.read,
            Read::Indexed { postings: _, blocks: _ }
                | Read::Range { kind: Storage::Changes(Entry::Extrinsics), source: _, blocks: _ }
        ) {
            return Ok(true);
        }
        if self.postings.is_none()
            && let Read::Indexed { postings, blocks: _ } = &input.read
        {
            self.postings =
                Some(postings.prepare(blocks.clone(), self.reverse, self.context.memory_pool())?);
        }
        if let Some(runs) = input.calls()
            && let Some(passed) = runs.skip(block, &mut self.output)?
        {
            let prepared = self.postings.as_mut().expect("typed calls seek their name");
            prepared.skip(passed, Entry::Extrinsics)?;
            return Ok(false);
        }
        if let Some(typed) = input.typed.as_deref() {
            self.active = Some(self.decoding(bound, None).recipe(typed, block)?);
        }
        Ok(true)
    }

    fn next_native(&mut self, bound: NonZeroUsize) -> Result<Option<native::Source>> {
        let source = Arc::clone(&self.source);
        let count = source.inputs.len();
        // Bound: consume one input per pass until one is selected, none remain or an error occurs.
        loop {
            if self.next_input >= count {
                return Ok(None);
            }
            let index = if self.reverse == Direction::Reverse {
                count - self.next_input - 1
            } else {
                self.next_input
            };
            let input = source.inputs.get(index).expect("the index is below the input count");
            let admitting = match &self.scan {
                Some(scan) => scan.admitting()?,
                None => Vec::new(),
            };
            let admitted = history::selected(input, &admitting)?;
            if !admitted || !self.enter(&source, index, bound)? {
                if admitted && self.postings.is_some() {
                    continue;
                }
                self.postings = None;
                self.remaining = None;
                self.next_input += 1;
                continue;
            }
            let reading = native::Reading {
                context: &self.context,
                scan: self.scan.as_ref(),
                counters: self.counters.clone(),
                batch_size: bound,
            };
            if let Some(prepared) = &mut self.postings {
                let (blocks, selected) = match self.active.as_deref() {
                    Some(decode::Recipe::Body { blocks, projection }) => {
                        (blocks, projection.call_selection())
                    }
                    _ => (input.blocks().expect("a hash reads a body range"), None),
                };
                let member = match selected {
                    Some(Selected::Absent) => {
                        prepared.skip(blocks.clone(), Entry::Extrinsics)?;
                        continue;
                    }
                    Some(Selected::Arm(tags)) => Some(tags.as_slice()),
                    Some(Selected::All) | None => self
                        .scan
                        .as_ref()
                        .and_then(|scan| scan.hash.as_ref())
                        .map(|digest| Occurrence::hash_prefix(&digest.0).as_slice()),
                };
                return native::indexed_rows(index, prepared, blocks, member, reading).map(Some);
            }
            let rows = native::rows(index, input, &mut self.remaining, admitting, reading)?;
            if self.remaining.is_none() {
                self.next_input += 1;
            }
            if rows.is_some() {
                return Ok(rows);
            }
        }
    }

    fn file(
        rows: &mut native::FileRows,
        source: &HistoryTable,
        scan: Option<&Scan>,
        bound: NonZeroUsize,
        admit: &mut Charge,
        active: &mut Option<Box<decode::Recipe>>,
        mut errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<decode::Batches>> {
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the cursor indexes a source input")
        };
        let entry = match &input.read {
            Read::Range {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                source: _,
                blocks: _,
            } => entry,
            Read::Point {
                entry: _,
                view: _,
                head: _,
                sources: _,
                block: _,
                blocks: _,
                prefix: _,
                exact: _,
                provenance: _,
                inputs: _,
            }
            | Read::Missing { blocks: _ }
            | Read::Indexed { postings: _, blocks: _ } => {
                unreachable!("file rows read files")
            }
        };
        let limit = shukuzo_store::schema::batch_rows(&source.schema);
        let limit = NonZeroUsize::new(limit).expect("a file decodes a nonempty window");
        rows.visit(step(input, scan, bound.min(limit)), |versions| {
            decode::versions(
                versions,
                entry,
                input.typed.as_deref(),
                decode::Decoding {
                    scan,
                    active,
                    paths: source.selection.as_ref().and_then(|(_, paths, _)| paths.as_deref()),
                    fields: &source.schema,
                    decoded: admit.split(0),
                    batch_size: bound,
                    ss58: source.ss58,
                    errors: errors.as_deref_mut(),
                    point_block: None,
                    view: source.view.as_ref(),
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
        scan: Option<&Scan>,
        bound: NonZeroUsize,
        admit: &mut Charge,
        active: &mut Option<Box<decode::Recipe>>,
        errors: Option<&mut crate::errors::Errors>,
    ) -> Result<Option<decode::Batches>> {
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the postings index a source input")
        };
        let typed = input.typed.as_deref();
        if typed.is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Bodies { source: _, calls: None })
        }) && source.schema.fields().is_empty()
            && scan.is_none_or(|scan| scan.hash.is_none() && scan.predicate.is_none())
        {
            let count = rows.count(bound)?;
            return Ok(count.map(|count| decode::counted(count, Arc::clone(&source.schema), bound)));
        }
        let mut raw = admit.split(0);
        let Some(batch) = rows.bodies(step(input, scan, bound), &mut raw)? else { return Ok(None) };
        let mut decoding = decode::Decoding {
            scan,
            active,
            paths: source.selection.as_ref().and_then(|(_, paths, _)| paths.as_deref()),
            fields: &source.schema,
            decoded: admit.split(0),
            batch_size: bound,
            ss58: source.ss58,
            errors,
            point_block: None,
            view: source.view.as_ref(),
        };
        decode::bodies(&batch, typed, &mut decoding).map(Some)
    }

    /// Opens the decoder of the next rows that were read whole; false where no such rows are
    /// being read or they have ended.
    fn owned(&mut self, bound: NonZeroUsize) -> Result<bool> {
        let Some(native::Source::Owned(rows)) = &mut self.rows else { return Ok(false) };
        let Some(next) = rows.next() else { return Ok(false) };
        let (index, native) = next?;
        let versions: core::result::Result<Vec<_>, _> = native.iter().map(Row::version).collect();
        let versions = versions.map_err(crate::error::external("history"))?;
        self.decoder = Some(self.decoded(index, &versions, bound)?);
        Ok(true)
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass drains one decoder batch or advances to the next finite input.
        loop {
            let bound = match self.scan.as_ref().and_then(|scan| scan.fetch) {
                Some(remaining) => {
                    let Some(remaining) = NonZeroUsize::new(remaining) else { return Ok(None) };
                    self.batch_size.min(remaining)
                }
                None => self.batch_size,
            };
            if let Some(batch) = self.decoder.as_mut().and_then(Iterator::next) {
                return Ok(Some(self.limited(batch?)));
            }
            self.decoder = None;
            if self.owned(bound)? {
                continue;
            }
            match &mut self.rows {
                Some(native::Source::File(rows))
                    if rows.countable()
                        && self.source.schema.fields().is_empty()
                        && self.scan.as_ref().is_none_or(|scan| scan.predicate.is_none()) =>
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
                        &mut self.active,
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
                        self.scan.as_ref(),
                        bound,
                        &mut self.output,
                        &mut self.active,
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
) -> Result<impl Iterator<Item = Result<RecordBatch>> + Send> {
    let configured = NonZeroUsize::new(context.session_config().batch_size());
    let Some(batch_size) = configured else { return Err(empty_batch_size()) };
    let reverse = scan.as_ref().map(|scan| scan.reverse).unwrap_or(Direction::Forward);
    let uses_errors = source
        .inputs
        .iter()
        .any(|input| input.typed.as_deref().is_some_and(history::Typed::uses_errors));
    let errors = if uses_errors && let Some(view) = &source.view {
        Some(crate::errors::Errors::new(
            view.clone(),
            source.ss58,
            crate::errors::ResolutionPoint::Execution,
            output.split(0),
        ))
    } else {
        None
    };
    Ok(Projection {
        source,
        context,
        scan,
        counters,
        output,
        batch_size,
        reverse,
        next_input: 0,
        postings: None,
        remaining: None,
        rows: None,
        decoder: None,
        active: None,
        errors,
    })
}
