use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::{Row, Storage};
use shukuzo_store::import::{Direction, Occurrence};

use crate::block::set::BlockSet;
use crate::calls::Selected;
use crate::history::native::{self, Counters};
use crate::history::{self, HistoryTable, Read, Scan, decode};

struct Projection {
    context: Arc<TaskContext>,
    scan: Scan,
    counters: Counters,
    batch_size: NonZeroUsize,
    next_input: usize,
    postings: Option<crate::lookup::Prepared>,
    /// The blocks of the current input still to read, once it is entered.
    remaining: Option<BlockSet>,
    rows: Option<native::Source>,
    decoder: Option<decode::Batches>,
    active: Option<Box<decode::Recipe>>,
    errors: Option<crate::errors::Errors>,
}

/// A single body or indexed extrinsic may fill the fetch on its own.
fn step(input: &history::Input, scan: &Scan, bound: NonZeroUsize) -> NonZeroUsize {
    if scan.fetch.is_none() {
        return bound;
    }
    if matches!(input.read, Read::Range { kind: Storage::Changes(Entry::Extrinsics), blocks: _ })
        || input.typed.as_deref().is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Bodies { source: _, calls: Some(_) })
        })
    {
        NonZeroUsize::MIN
    } else {
        bound
    }
}

impl Projection {
    fn decoding(&mut self, bound: NonZeroUsize) -> decode::Decoding<'_> {
        decode::Decoding {
            scan: &self.scan,
            active: &mut self.active,
            batch_size: bound,
            errors: self.errors.as_mut(),
            point_block: None,
        }
    }

    fn limited(&mut self, batch: RecordBatch) -> RecordBatch {
        let rows = batch.num_rows();
        let count = match self.scan.fetch.as_mut() {
            Some(remaining) => {
                let count = (*remaining).min(rows);
                *remaining -= count;
                count
            }
            None => rows,
        };
        if count == rows { batch } else { batch.slice(0, count) }
    }

    fn point(
        rows: &mut native::PointRows,
        mut decoding: decode::Decoding<'_>,
    ) -> Result<Option<decode::Batches>> {
        let Some((index, native)) = rows.advance()? else { return Ok(None) };
        let versions: core::result::Result<Vec<_>, _> = native.iter().map(Row::version).collect();
        let versions = versions.map_err(crate::error::external("history"))?;
        let input = decoding
            .scan
            .source
            .inputs
            .get(index)
            .expect("native rows are tagged with a source input");
        let Read::Point { entry, block, blocks: _, provenance: _ } = &input.read else {
            unreachable!("only point reads deliver owned rows")
        };
        decoding.point_block = Some(*block);
        decode::versions(&versions, entry, input.typed.as_deref(), &mut decoding).map(Some)
    }

    /// Enter the declaration before checking the coverage the scan is certain to need.
    fn enter(&mut self, source: &HistoryTable, index: usize, bound: NonZeroUsize) -> Result<bool> {
        let input = source.inputs.get(index).expect("the scan selects its inputs");
        let Some(blocks) = input.blocks() else { return Ok(true) };
        let pruning = &self.scan.pruning;
        let first = match &mut self.postings {
            Some(prepared) => {
                prepared.prune(pruning, &source.schema)?;
                prepared.block()?
            }
            None => {
                let remaining = match self.remaining.take() {
                    Some(remaining) => remaining,
                    None => blocks.clone(),
                };
                let remaining = pruning.blocks(remaining, &source.schema)?;
                let first = remaining.first(self.scan.reverse);
                self.remaining = Some(remaining);
                first
            }
        };
        let Some(block) = first else {
            self.postings = None;
            return Ok(false);
        };
        if let Some(typed) = input.typed.as_deref()
            && let Some(aligned) = typed.aligned.as_deref()
        {
            let body = match &typed.declared {
                history::Declared::Bodies { source: body, calls: _ } => Some(body),
                history::Declared::Storage(_) => None,
            };
            aligned.require(&source.client, block, body, &mut Charge::default())?;
        }
        if !matches!(
            input.read,
            Read::Indexed { postings: _, blocks: _ }
                | Read::Range { kind: Storage::Changes(Entry::Extrinsics), blocks: _ }
        ) {
            return Ok(true);
        }
        if self.postings.is_none()
            && let Read::Indexed { postings, blocks: _ } = &input.read
            && let Some(remaining) = self.remaining.take()
        {
            self.postings = Some(postings.prepare(remaining, self.scan.reverse));
        }
        if let Some(runs) = input.calls()
            && let Some(passed) = runs.skip(block, &mut Charge::default())?
        {
            let prepared = self.postings.as_mut().expect("typed calls seek their name");
            prepared.skip(passed, Entry::Extrinsics)?;
            return Ok(false);
        }
        if let Some(typed) = input.typed.as_deref() {
            self.active = Some(self.decoding(bound).recipe(typed, block)?);
        }
        Ok(true)
    }

    fn next_native(&mut self, bound: NonZeroUsize) -> Result<Option<native::Source>> {
        let source = Arc::clone(&self.scan.source);
        let count = source.inputs.len();
        // Bound: consume one input per pass until one is selected, none remain or an error occurs.
        loop {
            if self.next_input >= count {
                return Ok(None);
            }
            let index = if self.scan.reverse == Direction::Reverse {
                count - self.next_input - 1
            } else {
                self.next_input
            };
            let input = source.inputs.get(index).expect("the index is below the input count");
            if !self.enter(&source, index, bound)? {
                if self.postings.is_none() {
                    self.remaining = None;
                    self.next_input += 1;
                }
                continue;
            }
            let reading = native::Reading {
                context: &self.context,
                scan: &self.scan,
                counters: self.counters.clone(),
                batch_size: bound,
            };
            if let Some(prepared) = &mut self.postings {
                let (blocks, selected) = match self.active.as_deref() {
                    Some(decode::Recipe::Body { blocks, projection }) => {
                        (blocks.clone(), projection.call_selection())
                    }
                    _ => (input.blocks().expect("a hash reads a body range").hull(), None),
                };
                let member = match selected {
                    Some(Selected::Absent) => {
                        prepared.skip(blocks, Entry::Extrinsics)?;
                        continue;
                    }
                    Some(Selected::Arm(tags)) => Some(tags.as_slice()),
                    Some(Selected::All) | None => self
                        .scan
                        .hash
                        .as_ref()
                        .map(|digest| Occurrence::hash_prefix(&digest.0).as_slice()),
                };
                return native::indexed_rows(index, prepared, blocks, member, reading).map(Some);
            }
            let remaining = self.remaining.get_or_insert_default();
            let rows = native::rows(index, input, remaining, reading)?;
            if remaining.is_empty() {
                self.remaining = None;
                self.next_input += 1;
            }
            if rows.is_some() {
                return Ok(rows);
            }
        }
    }

    fn file(
        rows: &mut native::FileRows,
        mut decoding: decode::Decoding<'_>,
    ) -> Result<Option<decode::Batches>> {
        let scan = decoding.scan;
        let source = &scan.source;
        let bound = decoding.batch_size;
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the cursor indexes a source input")
        };
        let entry = match &input.read {
            Read::Range { kind: Storage::Changes(entry) | Storage::Snapshot(entry), blocks: _ } => {
                entry
            }
            Read::Point { entry: _, block: _, blocks: _, provenance: _ }
            | Read::Missing { blocks: _ }
            | Read::Indexed { postings: _, blocks: _ } => {
                unreachable!("file rows read files")
            }
        };
        let limit = shukuzo_store::schema::batch_rows(&source.schema);
        let limit = NonZeroUsize::new(limit).expect("a file decodes a nonempty window");
        rows.visit(step(input, scan, bound.min(limit)), |versions| {
            decode::versions(versions, entry, input.typed.as_deref(), &mut decoding).map(Some)
        })
    }

    /// The decoded bodies of the next extrinsics `rows` name, or their count where the scan
    /// decodes no column; none once they have ended.
    fn indexed(
        rows: &mut native::IndexedRows,
        mut decoding: decode::Decoding<'_>,
    ) -> Result<Option<decode::Batches>> {
        let scan = decoding.scan;
        let source = &scan.source;
        let bound = decoding.batch_size;
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the postings index a source input")
        };
        let typed = input.typed.as_deref();
        let bodies = typed.is_some_and(|typed| {
            matches!(typed.declared, history::Declared::Bodies { source: _, calls: None })
        }) && source.schema.fields().is_empty();
        if bodies && scan.hash.is_none() && scan.predicate.is_none() {
            let count = rows.count(bound)?;
            return Ok(count.map(|count| decode::counted(count, Arc::clone(&source.schema), bound)));
        }
        let Some(batch) = rows.bodies(step(input, scan, bound))? else { return Ok(None) };
        decode::bodies(&batch, typed, &mut decoding).map(Some)
    }

    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        // Bound: each pass drains one decoder batch or advances to the next finite input.
        loop {
            let bound = match self.scan.fetch {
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
            let Some(mut rows) = self.rows.take() else {
                self.rows = self.next_native(bound)?;
                if self.rows.is_none() {
                    return Ok(None);
                }
                continue;
            };
            let next = match &mut rows {
                native::Source::File(rows)
                    if rows.countable()
                        && self.scan.source.schema.fields().is_empty()
                        && self.scan.predicate.is_none() =>
                {
                    rows.count_versions(bound)?.map(|count| {
                        decode::counted(count, Arc::clone(&self.scan.source.schema), bound)
                    })
                }
                native::Source::File(rows) => Self::file(rows, self.decoding(bound))?,
                native::Source::Indexed(rows) => Self::indexed(rows, self.decoding(bound))?,
                native::Source::Owned(rows) => Self::point(rows, self.decoding(bound))?,
            };
            if let Some(batches) = next {
                self.rows = Some(rows);
                self.decoder = Some(batches);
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

pub(crate) fn batches(
    context: Arc<TaskContext>,
    scan: Scan,
    counters: Counters,
) -> impl Iterator<Item = Result<RecordBatch>> + Send {
    let batch_size = crate::table::batch_size(&context);
    let source = &scan.source;
    let uses_errors = source
        .inputs
        .iter()
        .any(|input| input.typed.as_deref().is_some_and(history::Typed::uses_errors));
    let errors = if uses_errors {
        Some(crate::errors::Errors::new(
            &source.client,
            crate::errors::ResolutionPoint::Execution,
            Charge::default(),
        ))
    } else {
        None
    };
    Projection {
        context,
        scan,
        counters,
        batch_size,
        next_input: 0,
        postings: None,
        remaining: None,
        rows: None,
        decoder: None,
        active: None,
        errors,
    }
}
