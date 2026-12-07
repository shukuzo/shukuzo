use crate::history::native::exhausted;
use crate::history::{Programs, Typed, compiled};
use crate::{error::external, table};
use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use core::num::NonZeroUsize;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Version;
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
    /// The reservation of the decoded batches, shared with the scan's output.
    pub decoded: Charge,
    /// The most rows in one batch.
    pub batch_size: NonZeroUsize,
    /// Whether the vectors that hold no value are decoded.
    pub empty: Emptiness,
}

#[derive(Clone)]
pub(crate) enum Recipe {
    Storage(Arc<schema::StorageProjection>),
    Body { projection: Arc<schema::BodyProjection>, signed: bool },
}

pub(crate) enum Declaration {
    Storage(Arc<schema::Storage>),
    Body(Arc<shukuzo_core::extrinsic::table::Table>),
}

impl Declaration {
    fn same(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Storage(left), Self::Storage(right)) => Arc::ptr_eq(left, right),
            (Self::Body(left), Self::Body(right)) => Arc::ptr_eq(left, right),
            (Self::Storage(_), Self::Body(_)) | (Self::Body(_), Self::Storage(_)) => false,
        }
    }
}

struct Shape {
    declaration: Declaration,
    columns: Option<Arc<[usize]>>,
    recipe: Recipe,
}

const _: () =
    assert!(size_of::<Shape>() <= 96, "a shape is retained per declaration and projection");

pub(crate) struct Shapes {
    shapes: Vec<Shape>,
    memory: Arc<MemoryReservation>,
    charge: Option<Charge>,
}

impl Shapes {
    pub(crate) const fn new(memory: Arc<MemoryReservation>) -> Self {
        Self { shapes: Vec::new(), memory, charge: None }
    }

    pub(crate) fn recipe(
        &mut self,
        declaration: Declaration,
        columns: Option<&Arc<[usize]>>,
        metadata: &shukuzo_store::runtime::Metadata,
        programs: Option<&Programs>,
    ) -> Result<Recipe> {
        let existing = self.shapes.iter().find(|shape| {
            declaration.same(&shape.declaration) && columns == shape.columns.as_ref()
        });
        if let Some(shape) = existing {
            return Ok(shape.recipe.clone());
        }
        let selected = programs.map(|programs| compiled(programs, metadata)).transpose()?;
        if self.charge.is_none() {
            self.charge = Some(table::charge(Arc::new(self.memory.new_empty()))?);
        }
        let charge = self.charge.as_mut().expect("a shape owns its preparation budget");
        let recipe = match &declaration {
            Declaration::Storage(storage) => {
                let projection = storage
                    .projection(columns.map(AsRef::as_ref), selected, charge.split(0))
                    .map_err(external("history projection"))?;
                Recipe::Storage(projection)
            }
            Declaration::Body(table) => {
                let signed = crate::signers::reads_account(
                    table,
                    selected.as_deref(),
                    columns.map(AsRef::as_ref),
                );
                let projection =
                    schema::body_projection(table, columns.cloned(), selected, charge.split(0))
                        .map_err(external("history projection"))?;
                Recipe::Body { projection, signed }
            }
        };
        charge
            .grow(2 * size_of::<Shape>())
            .map_err(StoreError::from)
            .map_err(external("history projection"))?;
        self.shapes.push(Shape { declaration, columns: columns.cloned(), recipe: recipe.clone() });
        Ok(recipe)
    }
}

fn finish_body(
    batch: RecordBatch,
    aligned: Option<&crate::storage::Aligned>,
    fields: &SchemaRef,
    mut charge: Charge,
) -> Result<RecordBatch> {
    if let Some(aligned) = aligned {
        let batch = aligned.project_charged(batch, fields, &mut charge)?;
        schema::output::owned(batch, charge).map_err(external("history"))
    } else {
        view(batch, fields, &mut charge)
    }
}

fn slice(batch: &RecordBatch, offset: &mut usize, batch_size: NonZeroUsize) -> Option<RecordBatch> {
    let length = (batch.num_rows() - *offset).min(batch_size.get());
    if length == 0 {
        return None;
    }
    let rows =
        if length == batch.num_rows() { batch.clone() } else { batch.slice(*offset, length) };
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

/// Decodes one delivery of `entry`'s versions into batches of at most the decoding's size.
pub(crate) fn versions(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    mut decoding: Decoding<'_>,
) -> Result<Batches> {
    let mut batches = Vec::new();
    decode(rows, entry, typed, &mut decoding, &mut batches)?;
    Ok(Box::new(batches.into_iter().map(Ok)))
}

fn decode(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let Some(typed) = typed.filter(|typed| !typed.runs.is_empty()) else {
        return run(rows, entry, typed, decoding, out);
    };
    let mut rest = rows;
    while let Some(first) = rest.first() {
        let index = run_of(typed, first.block)?;
        let mut length = 1;
        for row in rest.get(1..).unwrap_or(&[]) {
            if run_of(typed, row.block)? != index {
                break;
            }
            length += 1;
        }
        let Some((group, after)) = rest.split_at_checked(length) else {
            unreachable!("a run holds rows of the rest")
        };
        let Some(selected) = typed.runs.get(index) else {
            unreachable!("a run index comes from a position in the runs")
        };
        let typed = Typed {
            metadata: selected.metadata.clone(),
            storage: selected.storage.clone(),
            extrinsics: selected.extrinsics.clone(),
            prefix: typed.prefix.clone(),
            aligned: typed.aligned.clone(),
            removed: typed.removed.clone(),
            columns: typed.columns.clone(),
            projection: selected.projection.clone(),
            runs: Arc::from([]),
        };
        run(group, entry, Some(&typed), decoding, out)?;
        rest = after;
    }
    Ok(())
}

/// Decodes rows that one schema types, or that no run divides.
fn run(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    if let Some(typed) = typed
        && let Some(storage) = typed.storage.as_ref()
    {
        return stored(rows, entry, typed, storage, decoding, out);
    }
    imported(rows, entry, typed, decoding, out)
}

/// The run that types a version of `block`.
fn run_of(typed: &Typed, block: u32) -> Result<usize> {
    // reason: the range's first run types a retained value written before the range.
    let Some(found) = typed.runs.iter().position(|run| block <= *run.blocks.end()) else {
        return Err(after_range(block));
    };
    Ok(found)
}

fn stored(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: &Typed,
    storage: &Arc<schema::Storage>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    if typed.columns.as_ref().is_some_and(|columns| columns.is_empty()) {
        return push_counted(rows.len(), decoding, out);
    }
    let mut charge = decoding.decoded.split(0);
    let limit = Some(decoding.batch_size);
    let mut batches = match &typed.projection {
        Some(Recipe::Storage(projection)) => {
            projection.versions(rows, entry, limit, charge.split(0))
        }
        Some(Recipe::Body { projection: _, signed: _ }) | None => storage.decode_versions(
            rows,
            entry,
            typed.columns.as_deref(),
            value_selection(decoding.value_paths, Some(typed))?,
            limit,
            charge.split(0),
        ),
    }
    .map_err(external("history"))?;
    while let Some(batch) = batches.read(&mut charge).map_err(external("history"))? {
        let batch = match &typed.aligned {
            Some(aligned) => aligned.project(batch, decoding.fields)?,
            None => batch,
        };
        out.push(view(batch, decoding.fields, &mut charge)?);
    }
    Ok(())
}

fn imported(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mode = if decoding.empty == Emptiness::Excluded {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    let columns = typed.and_then(|typed| typed.columns.as_ref());
    if columns.is_some_and(|columns| columns.is_empty()) {
        let count = shukuzo_store::import::count(entry, rows, mode).map_err(external("history"))?;
        return push_counted(count, decoding, out);
    }
    let mut raw = decoding.decoded.split(0);
    if let Some(typed) = typed
        && let Some(Recipe::Body { projection, signed }) = &typed.projection
    {
        let mut charge = raw.split(0);
        let batches = projection.versions(rows, mode, raw).map_err(external("history"))?;
        if *signed {
            let declaration = typed.extrinsics.as_ref().expect("the body recipe has a declaration");
            batches.validate(|block, index, bytes| {
                crate::signers::check(declaration, block, index, bytes, &mut charge)
            })?;
        }
        return push_bodies(batches, Some(typed), decoding, charge, out);
    }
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
        let selected = value_selection(decoding.value_paths, typed)?;
        crate::signers::strict(
            &batch,
            extrinsics,
            selected.as_deref(),
            columns.map(Arc::as_ref),
            &mut raw,
        )?;
        let batches =
            schema::decode_extrinsics_selected(batch, extrinsics, columns.cloned(), selected, raw)
                .map_err(external("history"))?;
        return push_bodies(batches, typed, decoding, charge, out);
    }
    push_sliced(&view(batch, decoding.fields, &mut raw)?, decoding.batch_size, out);
    Ok(())
}

/// Decodes every window of `batches` into `out`, each charged to its own part of `charge`.
fn push_bodies(
    mut batches: schema::ExtrinsicBatches<'_>,
    typed: Option<&Typed>,
    decoding: &Decoding<'_>,
    mut charge: Charge,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let aligned = typed.and_then(|typed| typed.aligned.as_deref());
    loop {
        let mut window = charge.split(0);
        let Some(batch) = batches.read(&mut window).map_err(external("history"))? else {
            return Ok(());
        };
        let batch = finish_body(batch, aligned, decoding.fields, window)?;
        push_sliced(&batch, decoding.batch_size, out);
    }
}

fn push_sliced(batch: &RecordBatch, batch_size: NonZeroUsize, out: &mut Vec<RecordBatch>) {
    let mut offset = 0;
    while let Some(rows) = slice(batch, &mut offset, batch_size) {
        out.push(rows);
    }
}

fn push_counted(count: usize, decoding: &Decoding<'_>, out: &mut Vec<RecordBatch>) -> Result<()> {
    for batch in counted(count, Arc::clone(decoding.fields), decoding.batch_size) {
        out.push(batch?);
    }
    Ok(())
}

pub(crate) fn counted(count: usize, fields: SchemaRef, batch_size: NonZeroUsize) -> Batches {
    Box::new(
        (0..count)
            .step_by(batch_size.get())
            .map(move |offset| counted_batch((count - offset).min(batch_size.get()), &fields)),
    )
}

fn counted_batch(count: usize, fields: &SchemaRef) -> Result<RecordBatch> {
    RecordBatch::try_new_with_options(
        Arc::clone(fields),
        Vec::new(),
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(count)),
    )
    .map_err(DataFusionError::from)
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
    let held = charge.bytes();
    schema::output::owned(view, charge.split(held)).map_err(external("history"))
}
