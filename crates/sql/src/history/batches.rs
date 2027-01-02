use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::RecordBatch;
use datafusion::common::Result;
use datafusion::execution::TaskContext;
use parity_scale_codec::Encode as _;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Storage;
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

fn is_posted_column(name: &str) -> bool {
    matches!(name, "block" | "timestamp" | "extrinsic")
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

/// The rows of `input`'s files to ask the node for at once.
pub(crate) fn window(input: &history::Input, scan: &Scan, bound: NonZeroUsize) -> NonZeroUsize {
    let limit = shukuzo_store::schema::batch_rows(&scan.source.schema);
    let limit = NonZeroUsize::new(limit).expect("a file decodes a nonempty window");
    step(input, scan, bound.min(limit))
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
        let source = &decoding.scan.source;
        let input = source.inputs.get(rows.index()).expect("the rows index a source input");
        let Read::Point { entry, block, blocks: _, provenance: _ } = &input.read else {
            unreachable!("only point reads deliver pages")
        };
        decoding.point_block = Some(*block);
        rows.visit(|versions| {
            decode::versions(versions, entry, input.typed.as_deref(), &mut decoding).map(Some)
        })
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
                let remaining = pruning.blocks(&source.client, remaining, &source.schema)?;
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
            aligned.require(&source.client, block, body)?;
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
            && let Some(passed) = runs.skip(block)?
        {
            let prepared = self.postings.as_mut().expect("typed calls seek their name");
            prepared.skip(passed, Entry::Extrinsics)?;
            return Ok(false);
        }
        let eager = self
            .postings
            .as_ref()
            .is_none_or(|prepared| prepared.occurrence() == Occurrence::Calls);
        if eager && let Some(typed) = input.typed.as_deref() {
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
            if self.postings.is_some() {
                let rows = self.next_postings_rows(index, input, bound)?;
                if rows.is_some() {
                    return Ok(rows);
                }
                continue;
            }
            let reading = native::Reading {
                context: &self.context,
                scan: &self.scan,
                counters: self.counters.clone(),
                batch_size: bound,
            };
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

    fn next_postings_rows(
        &mut self,
        index: usize,
        input: &history::Input,
        bound: NonZeroUsize,
    ) -> Result<Option<native::Source>> {
        let reading = native::Reading {
            context: &self.context,
            scan: &self.scan,
            counters: self.counters.clone(),
            batch_size: bound,
        };
        let prepared = self.postings.as_mut().expect("next_postings_rows requires active postings");
        if prepared.occurrence() == Occurrence::Calls {
            let (blocks, selected) = match self.active.as_deref() {
                Some(decode::Recipe::Body { blocks, projection }) => {
                    (blocks.clone(), projection.call_selection())
                }
                _ => (input.blocks().expect("indexed bodies read a block range").hull(), None),
            };
            let members: Vec<Vec<u8>> = match selected {
                Some(Selected::Absent) => {
                    prepared.skip(blocks, Entry::Extrinsics)?;
                    return Ok(None);
                }
                Some(Selected::Arms(tags)) => {
                    tags.iter().map(|tag| tag.as_slice().encode()).collect()
                }
                Some(Selected::All | Selected::Broad { pallets: _, arms: _ }) | None => {
                    unreachable!("Occurrence::Calls always selects concrete arms")
                }
            };
            return native::indexed_rows(index, prepared, blocks, &members, reading).map(Some);
        }
        let blocks = input.blocks().expect("indexed bodies read a block range").hull();
        let members: Vec<Vec<u8>> = match &self.scan.hash {
            Some(digest) => vec![Occurrence::hash_prefix(&digest.0).as_slice().encode()],
            None => Vec::new(),
        };
        native::indexed_rows(index, prepared, blocks, &members, reading).map(Some)
    }

    fn file(
        rows: &mut native::FileRows,
        mut decoding: decode::Decoding<'_>,
    ) -> Result<Option<decode::Batches>> {
        let scan = decoding.scan;
        let source = &scan.source;
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the cursor indexes a source input")
        };
        let entry = input.entry().expect("file rows read an entry");
        rows.visit(window(input, scan, decoding.batch_size), |versions| {
            decode::versions(versions, entry, input.typed.as_deref(), &mut decoding).map(Some)
        })
    }

    /// The decoded bodies of the next extrinsics `rows` name, or their count where the scan
    /// decodes no column; none once they have ended.
    fn indexed(
        rows: &mut native::IndexedRows,
        page_size: NonZeroUsize,
        mut decoding: decode::Decoding<'_>,
    ) -> Result<Option<decode::Batches>> {
        let scan = decoding.scan;
        let source = &scan.source;
        let bound = decoding.batch_size;
        let Some(input) = source.inputs.get(rows.index()) else {
            unreachable!("the postings index a source input")
        };
        let typed = input.typed.as_deref();
        let signer_only = matches!(
            &input.read,
            Read::Indexed { postings, blocks: _ } if postings.occurrence() == Occurrence::Signers
        ) && !input.is_calls();
        let unhashed_signer = signer_only && scan.hash.is_none();
        let output_posted =
            source.schema.fields().iter().all(|field| is_posted_column(field.name()));
        let filter_posted = scan.predicate.as_ref().is_none_or(|predicate| {
            predicate.schema.fields().iter().all(|field| is_posted_column(field.name()))
        });
        if unhashed_signer && output_posted && filter_posted {
            if source.schema.fields().is_empty() && scan.predicate.is_none() {
                let count = rows.count()?;
                return Ok(
                    count.map(|count| decode::counted(count, Arc::clone(&source.schema), bound))
                );
            }
            let take = if scan.predicate.is_some() { page_size } else { bound };
            let Some(batch) = rows.postings(take, &source.schema, scan.predicate.as_deref())?
            else {
                return Ok(None);
            };
            return Ok(Some(Box::new(core::iter::once(Ok(batch)))));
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
                native::Source::Counted(count) => {
                    let fields = Arc::clone(&self.scan.source.schema);
                    self.decoder = Some(decode::counted(*count, fields, bound));
                    continue;
                }
                native::Source::File(rows) if rows.counts() => rows.count(bound)?.map(|count| {
                    decode::counted(count, Arc::clone(&self.scan.source.schema), bound)
                }),
                native::Source::File(rows) => Self::file(rows, self.decoding(bound))?,
                native::Source::Indexed(rows) => {
                    let page_size = self.batch_size;
                    Self::indexed(rows, page_size, self.decoding(bound))?
                }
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
        Some(crate::errors::Errors::new(&source.client, crate::errors::ResolutionPoint::Execution))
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
