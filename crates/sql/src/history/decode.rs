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
use shukuzo_store::file::{Row, Version};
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
                aligned: self.typed.aligned.clone(),
                removed: self.typed.removed.clone(),
                columns: self.typed.columns.clone(),
                projection: run.projection.clone(),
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
    aligned: Option<Arc<crate::storage::Aligned>>,
    batches: Option<schema::Batches>,
    _memory: MemoryReservation,
    charge: Charge,
    fields: SchemaRef,
}

impl Stored {
    fn advance(&mut self) -> Result<Option<RecordBatch>> {
        let Some(batches) = &mut self.batches else { return Ok(None) };
        let Some(batch) = batches.read(&mut self.charge).map_err(external("history"))? else {
            self.batches = None;
            return Ok(None);
        };
        let batch = match &self.aligned {
            Some(aligned) => aligned.project(batch, &self.fields)?,
            None => batch,
        };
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
    aligned: Option<Arc<crate::storage::Aligned>>,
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
            let mut charge = self.charge.split(0);
            let Some(batch) = batches.read(&mut charge).map_err(external("history"))? else {
                self.batches = None;
                return Ok(None);
            };
            let batch = finish_body(batch, self.aligned.as_deref(), &self.fields, charge)?;
            if batch.num_rows() <= self.batch_size.get() {
                return Ok(Some(batch));
            }
            self.current = Some(batch);
            self.offset = 0;
        }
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
        schema::output::publish(batch, charge).map_err(external("history"))
    } else {
        view(batch, fields, &mut charge)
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
    imported(rows, entry, typed, decoding)
}

pub(crate) fn versions(
    rows: &mut dyn Iterator<Item = core::result::Result<Version<'_>, StoreError>>,
    entry: &Entry,
    typed: &Typed,
    fields: &SchemaRef,
    value_paths: Option<&Programs>,
    mut decoded: Charge,
) -> Result<Option<RecordBatch>> {
    let Some(storage) = &typed.storage else { unreachable!("versions are typed storage") };
    let columns = typed.columns.clone();
    // Every source provides a finite upper bound for one synchronous delivery.
    let (_, cap) = rows.size_hint();
    let Some(cap) = cap else { return Err(exhausted("unbounded storage delivery")) };
    let mut workspace = decoded.split(0);
    workspace
        .grow(cap * size_of::<Version<'_>>())
        .map_err(StoreError::from)
        .map_err(external("history"))?;
    let mut versions = Vec::with_capacity(cap);
    for row in rows {
        versions.push(row.map_err(external("history"))?);
    }
    let batch = match &typed.projection {
        Some(Recipe::Storage(projection)) => projection.versions(&versions, entry, &mut decoded),
        Some(Recipe::Body { projection: _, signed: _ }) | None => storage.decode_versions(
            &versions,
            entry,
            columns,
            value_selection(value_paths, Some(typed))?,
            &mut decoded,
        ),
    }
    .map_err(external("history"))?;
    let Some(batch) = batch else { return Ok(None) };
    let batch = match &typed.aligned {
        Some(aligned) => aligned.project(batch, fields)?,
        None => batch,
    };
    view(batch, fields, &mut decoded).map(Some)
}

fn stored(
    rows: Vec<Row>,
    entry: &Entry,
    typed: &Typed,
    storage: &Arc<schema::Storage>,
    decoding: Decoding<'_>,
) -> Result<Batches> {
    let Decoding { fields, value_paths, memory, decoded, batch_size, empty: _ } = decoding;
    let columns = typed.columns.clone();
    if columns.as_ref().is_some_and(|columns| columns.is_empty()) {
        let count = schema::Storage::count_native_rows(&rows).map_err(external("history"))?;
        return Ok(counted(count, Arc::clone(fields), batch_size));
    }
    let mut charge = decoded;
    let batches = match &typed.projection {
        Some(Recipe::Storage(projection)) => {
            projection.rows(rows, entry, Some(batch_size), charge.split(0))
        }
        Some(Recipe::Body { projection: _, signed: _ }) | None => storage.decode_rows(
            rows,
            entry,
            columns,
            value_selection(value_paths, Some(typed))?,
            Some(batch_size),
            charge.split(0),
        ),
    }
    .map_err(external("history"))?;
    Ok(Box::new(Stored {
        aligned: typed.aligned.clone(),
        batches: Some(batches),
        _memory: memory,
        charge,
        fields: Arc::clone(fields),
    }))
}

fn imported(
    rows: Vec<Row>,
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: Decoding<'_>,
) -> Result<Batches> {
    let Decoding { fields, value_paths, memory: _, decoded, batch_size, empty } = decoding;
    let mode = if empty == Emptiness::Excluded {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    let columns = typed.and_then(|typed| typed.columns.as_ref());
    if columns.is_some_and(|columns| columns.is_empty()) {
        let count =
            shukuzo_store::import::count(entry, &rows, mode).map_err(external("history"))?;
        return Ok(counted(count, Arc::clone(fields), batch_size));
    }
    let mut raw = decoded;
    if let Some(typed) = typed
        && let Some(Recipe::Body { projection, signed }) = &typed.projection
    {
        let mut charge = raw.split(0);
        let batches = projection.native(rows, mode, raw).map_err(external("history"))?;
        if *signed {
            let declaration = typed.extrinsics.as_ref().expect("the body recipe has a declaration");
            batches.validate(|block, index, bytes| {
                crate::signers::check(declaration, block, index, bytes, &mut charge)
            })?;
        }
        return Ok(body_windows(batches, Some(typed), fields, batch_size, charge));
    }
    let bytes = shukuzo_store::import::batch_bytes(entry, &rows).map_err(external("history"))?;
    raw.grow(bytes).map_err(StoreError::from).map_err(external("history"))?;
    let keys = if typed.is_none() {
        shukuzo_store::import::Keys::Complete
    } else {
        shukuzo_store::import::Keys::Suffix
    };
    let batch =
        shukuzo_store::import::batch(entry, &rows, keys, mode).map_err(external("history"))?;
    if let Some(extrinsics) = typed.and_then(|typed| typed.extrinsics.as_ref()) {
        let charge = raw.split(0);
        let selected = value_selection(value_paths, typed)?;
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
        return Ok(body_windows(batches, typed, fields, batch_size, charge));
    }
    let batch = view(batch, fields, &mut raw)?;
    Ok(Box::new(Whole { batch: Some(batch), offset: 0, batch_size }))
}

fn body_windows(
    batches: schema::ExtrinsicBatches,
    typed: Option<&Typed>,
    fields: &SchemaRef,
    batch_size: NonZeroUsize,
    charge: Charge,
) -> Batches {
    Box::new(Bodies {
        aligned: typed.and_then(|typed| typed.aligned.clone()),
        batches: Some(batches),
        current: None,
        offset: 0,
        charge,
        fields: Arc::clone(fields),
        batch_size,
    })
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
    let bytes = table::batch_bytes(&view);
    charge.resize(bytes).map_err(StoreError::from).map_err(external("history"))?;
    schema::output::owned(view, charge.split(bytes)).map_err(external("history"))
}
