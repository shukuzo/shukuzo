use core::num::NonZeroUsize;
use core::ops::RangeInclusive;
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Row, Storage, Version};
use shukuzo_store::import::Direction;

use crate::history::decode::{self, Emptiness};
use crate::history::native::{self, Counters};
use crate::history::{self, HistoryTable, Read, Scan};

enum Prepared {
    Bodies(history::Input),
    Indexed(crate::lookup::Prepared),
}

const _: () = assert!(size_of::<Prepared>() <= 512, "a scan holds one capture per remaining input");

struct Projection {
    source: Arc<HistoryTable>,
    context: Arc<TaskContext>,
    scan: Option<Scan>,
    counters: Option<Counters>,
    output: Charge,
    batch_size: NonZeroUsize,
    reverse: Direction,
    next_input: usize,
    prepared: Vec<Prepared>,
    remaining: Option<RangeInclusive<u32>>,
    rows: Option<native::Source>,
    decoder: Option<decode::Batches>,
    active: Option<Box<decode::Recipe>>,
    errors: Option<crate::errors::Errors>,
}

impl Projection {
    fn limited(&mut self, batch: RecordBatch) -> Option<RecordBatch> {
        let rows = batch.num_rows();
        if rows == 0 {
            return None;
        }
        let count = match self.scan.as_mut().and_then(|scan| scan.fetch.as_mut()) {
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
        versions: &[Version<'_>],
        bound: NonZeroUsize,
    ) -> Result<decode::Batches> {
        let source = Arc::clone(&self.source);
        let Some(input) = source.inputs.get(index) else {
            unreachable!("native rows are tagged with an input of the source")
        };
        let (entry, empty, point_block) = match &input.read {
            Read::File {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                view: _,
                blocks: _,
                allocation: _,
            } => {
                let excluded = self.scan.as_ref().is_some_and(|scan| scan.exclude_empty);
                (entry, if excluded { Emptiness::Excluded } else { Emptiness::Kept }, None)
            }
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
            } => (entry, Emptiness::Kept, Some(*block)),
            Read::Bodies { view: _, head: _, blocks: _, pool: _ }
            | Read::Indexed { postings: _, blocks: _ } => {
                unreachable!("body scans do not deliver owned rows")
            }
        };
        decode::versions(
            versions,
            entry,
            input.typed.as_deref(),
            self.decoding(bound, empty, point_block),
        )
    }

    fn decoding(
        &mut self,
        bound: NonZeroUsize,
        empty: Emptiness,
        point_block: Option<u32>,
    ) -> decode::Decoding<'_> {
        decode::Decoding {
            scan: self.scan.as_ref(),
            active: &mut self.active,
            paths: self.source.selection.as_ref().map(|(_, paths)| paths.as_ref()),
            fields: &self.source.schema,
            decoded: self.output.split(0),
            batch_size: bound,
            empty,
            ss58: self.source.ss58,
            errors: self.errors.as_mut(),
            point_block,
            view: self.source.view.as_ref(),
        }
    }

    fn prepare_inputs(
        &mut self,
        source: &HistoryTable,
        index: usize,
        fetch: Option<usize>,
    ) -> Result<()> {
        let indices = match (fetch, self.reverse) {
            (Some(_), _) => index..index + 1,
            (None, Direction::Forward) => index..source.inputs.len(),
            (None, Direction::Reverse) => 0..index + 1,
        };
        for input in source.inputs.get(indices).expect("the scan selects its inputs") {
            let prepared = match &input.read {
                Read::Indexed { postings, blocks } => Prepared::Indexed(postings.prepare(
                    blocks.clone(),
                    self.reverse,
                    fetch,
                    self.context.memory_pool(),
                    None,
                )?),
                Read::Bodies { view, head, blocks, pool } => {
                    let range = self.remaining.as_ref().unwrap_or(blocks);
                    let (captured, span) = history::capture(
                        view,
                        head,
                        &Entry::Extrinsics,
                        range,
                        fetch.map(|_| self.reverse),
                        Some(&history::query(pool)?),
                    )?;
                    self.remaining = history::after(range, &span, self.reverse);
                    if fetch.is_none() && source.inputs.len() > 1 {
                        captured
                            .require(&BTreeSet::from([Entry::Extrinsics]), span.clone(), None)
                            .map_err(crate::error::external("extrinsics"))?;
                    }
                    Prepared::Bodies(history::Input {
                        typed: input.typed.clone(),
                        read: Read::File {
                            view: Arc::new(captured),
                            kind: Storage::Changes(Entry::Extrinsics),
                            blocks: span,
                            allocation: None,
                        },
                    })
                }
                Read::Point {
                    view: _,
                    head: _,
                    sources: _,
                    entry: _,
                    block: _,
                    blocks: _,
                    prefix: _,
                    exact: _,
                    provenance: _,
                    inputs: _,
                }
                | Read::File { view: _, kind: _, blocks: _, allocation: _ } => {
                    unreachable!("body scans read only bodies")
                }
            };
            self.output.reserve(&mut self.prepared, 1).map_err(crate::lookup::memory)?;
            self.prepared.push(prepared);
        }
        if self.reverse == Direction::Forward {
            self.prepared.reverse();
        }
        Ok(())
    }

    /// A scan still passes the blocks in which a call is absent.
    fn pass(&self, input: &Read, blocks: RangeInclusive<u32>, fetch: Option<usize>) -> Result<()> {
        if let Read::Indexed { postings, blocks: _ } = input {
            return postings
                .prepare(blocks, self.reverse, fetch, self.context.memory_pool(), None)?
                .skip();
        }
        let Read::Bodies { view, head, blocks: _, pool } = input else {
            unreachable!("a call reads bodies")
        };
        let query = history::query(pool)?;
        let mut remaining = Some(blocks);
        // Bound: each iteration requires one more covered part of this runtime.
        while let Some(range) = remaining {
            let (history, span) = history::capture(
                view,
                head,
                &Entry::Extrinsics,
                &range,
                fetch.map(|_| self.reverse),
                Some(&query),
            )?;
            remaining = history::after(&range, &span, self.reverse);
            history
                .require(&BTreeSet::from([Entry::Extrinsics]), span, None)
                .map_err(crate::error::external("extrinsics"))?;
        }
        Ok(())
    }

    /// Enter the declaration before checking the coverage the scan is certain to need.
    fn enter(&mut self, source: &HistoryTable, index: usize, bound: NonZeroUsize) -> Result<bool> {
        let input = source.inputs.get(index).expect("the scan selects its inputs");
        if let Some(aligned) = input.typed.as_ref().and_then(|typed| typed.aligned.as_deref())
            && let Some(range) = input.blocks()
            && let Some(view) = &source.view
        {
            let body = input.typed.as_ref().and_then(|typed| match &typed.declared {
                history::Declared::Bodies { source: body, calls: _ } => Some(body),
                history::Declared::Storage(_) => None,
            });
            aligned.require(view, *range.start(), body, &mut self.output)?;
        }
        let (Read::Bodies { blocks, view: _, head: _, pool: _ }
        | Read::Indexed { blocks, postings: _ }) = &input.read
        else {
            return Ok(true);
        };
        let range = self.remaining.as_ref().unwrap_or(blocks);
        let fetch = self.scan.as_ref().and_then(|scan| scan.fetch);
        if let Some(runs) = input.calls()
            && let Some(passed) = runs.skip(range, self.reverse, &mut self.output)?
        {
            let remaining = history::after(range, &passed, self.reverse);
            if fetch.is_some() {
                self.pass(&input.read, passed, fetch)?;
            } else if source.inputs.len() == 1 && self.remaining.is_none() {
                self.pass(&input.read, blocks.clone(), None)?;
            } else if source.inputs.len() > 1 && self.prepared.is_empty() {
                self.prepare_inputs(source, index, None)?;
            }
            self.remaining = remaining;
            return Ok(false);
        }
        let entered = self.prepared.last_mut();
        let opening = entered.is_none();
        if let Some(typed) = input.typed.as_deref() {
            let block = match entered {
                Some(Prepared::Indexed(prepared)) => {
                    let Some(block) = prepared.block()? else { return Ok(false) };
                    block
                }
                None | Some(Prepared::Bodies(_)) => match self.reverse {
                    Direction::Forward => *range.start(),
                    Direction::Reverse => *range.end(),
                },
            };
            self.active = Some(self.decoding(bound, Emptiness::Kept, None).recipe(typed, block)?);
        }
        if opening {
            self.prepare_inputs(source, index, fetch)?;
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
                Some(scan) => history::admitting(&scan.pruning)?,
                None => Vec::new(),
            };
            let admitted = history::selected(input, &admitting)?;
            if !admitted || !self.enter(&source, index, bound)? {
                if admitted && self.remaining.is_some() {
                    continue;
                }
                self.remaining = None;
                let _ = self.prepared.pop();
                self.next_input += 1;
                continue;
            }
            let reading = native::Reading {
                context: &self.context,
                scan: self.scan.as_ref(),
                counters: self.counters.clone(),
                batch_size: bound,
            };
            if let Some(Prepared::Indexed(prepared)) = self.prepared.last_mut() {
                let Some(decode::Recipe::Body { blocks, projection: _ }) = self.active.as_deref()
                else {
                    unreachable!("signer postings have an envelope")
                };
                return native::indexed_rows(index, prepared, blocks, reading).map(Some);
            }
            let bound_input = self.prepared.pop();
            let selected = match &bound_input {
                Some(Prepared::Bodies(captured)) => captured,
                None => input,
                Some(Prepared::Indexed(_)) => unreachable!("an index has its own cursor"),
            };
            let rows = native::rows(index, selected, admitting, reading)?;
            if self.remaining.is_none() {
                self.next_input += 1;
            }
            return Ok(Some(rows));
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
            Read::Bodies { view: _, head: _, blocks: _, pool: _ } => &Entry::Extrinsics,
            Read::File {
                kind: Storage::Changes(entry) | Storage::Snapshot(entry),
                view: _,
                blocks: _,
                allocation: _,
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
            | Read::Indexed { postings: _, blocks: _ } => {
                unreachable!("file rows read files")
            }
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
                    scan,
                    active,
                    paths: source.selection.as_ref().map(|(_, paths)| paths.as_ref()),
                    fields: &source.schema,
                    decoded: admit.split(0),
                    batch_size: bound,
                    empty,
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
            && scan.is_none_or(|scan| scan.hash.is_none())
        {
            let count = rows.count(bound)?;
            return Ok(count.map(|count| decode::counted(count, Arc::clone(&source.schema), bound)));
        }
        let mut raw = admit.split(0);
        let Some(batch) = rows.bodies(bound, &mut raw)? else { return Ok(None) };
        let mut decoding = decode::Decoding {
            scan,
            active,
            paths: source.selection.as_ref().map(|(_, paths)| paths.as_ref()),
            fields: &source.schema,
            decoded: admit.split(0),
            batch_size: bound,
            empty: Emptiness::Kept,
            ss58: source.ss58,
            errors,
            point_block: None,
            view: source.view.as_ref(),
        };
        decode::bodies(batch, raw, typed, &mut decoding).map(Some)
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
        prepared: Vec::new(),
        remaining: None,
        rows: None,
        decoder: None,
        active: None,
        errors,
    })
}
