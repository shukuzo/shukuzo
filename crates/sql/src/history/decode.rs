use crate::history::native::exhausted;
use crate::history::{Declared, Run, Typed};
use crate::{error::external, storage, table};
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use core::num::NonZeroUsize;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::memory_pool::MemoryReservation;
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::{Program, Selection};
use shukuzo_core::extrinsic::table::DeclaredBody;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::storage::KeyBatch;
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
    /// The reservation of the decoded batches, shared with the scan's output.
    pub decoded: Charge,
    /// The most rows in one batch.
    pub batch_size: NonZeroUsize,
    /// Whether the vectors that hold no value are decoded.
    pub empty: Emptiness,
    /// The chain's SS58 prefix when formatting declared accounts as text.
    pub ss58: Option<shukuzo_core::ss58::Format>,
    /// Block-bound resolver for selected `sp_runtime::ModuleError` values.
    pub errors: Option<&'shape mut crate::errors::Errors>,
    /// For point reads (`VERSION AS OF block`), the requested point block whose declaration types
    /// the rows; `None` for history reads where each row resolves at its own `row.block`.
    pub point_block: Option<u32>,
}

#[derive(Clone)]
pub(crate) enum Recipe {
    Storage(Arc<DeclaredStorage>),
    Body(Arc<DeclaredBodyProjection>),
}

pub(crate) enum Declaration {
    Storage(Arc<storage::Declaration>),
    Body(Arc<storage::BodyDeclaration>),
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

#[derive(Clone, Copy)]
enum StorageColumn {
    Key(usize),
    Block,
    Hashed,
    Value,
}

pub(crate) struct DeclaredStorage {
    fields: SchemaRef,
    columns: Vec<StorageColumn>,
    hashers: Vec<StorageHasher>,
    key_mask: Vec<bool>,
    keys: Vec<Program>,
    pub(super) value: Program,
    decode_value: bool,
    limit: usize,
    _charge: Charge,
}

#[derive(Clone, Copy)]
enum BodyColumn {
    Index,
    Block,
    Hashed,
    Value,
}

pub(crate) struct DeclaredBodyProjection {
    fields: SchemaRef,
    columns: Vec<BodyColumn>,
    pub(super) body: Option<DeclaredBody>,
    limit: usize,
    _charge: Charge,
}

struct Shape {
    declaration: Declaration,
    columns: Option<Arc<[usize]>>,
    removed: bool,
    recipe: Recipe,
}

pub(crate) struct Shapes {
    shapes: Vec<Shape>,
    memory: Arc<MemoryReservation>,
    charge: Option<Charge>,
    ss58: Option<shukuzo_core::ss58::Format>,
}

impl Shapes {
    pub(crate) const fn new(
        memory: Arc<MemoryReservation>,
        ss58: Option<shukuzo_core::ss58::Format>,
    ) -> Self {
        Self { shapes: Vec::new(), memory, charge: None, ss58 }
    }

    pub(crate) fn recipe(
        &mut self,
        declaration: Declaration,
        columns: Option<&Arc<[usize]>>,
        target: &SchemaRef,
        aligned: Option<&storage::Aligned>,
        value_paths: Option<&[Vec<usize>]>,
        removed: bool,
    ) -> Result<Recipe> {
        let existing = self.shapes.iter().find(|shape| {
            declaration.same(&shape.declaration)
                && columns == shape.columns.as_ref()
                && shape.removed == removed
        });
        if let Some(shape) = existing {
            return Ok(shape.recipe.clone());
        }
        if self.charge.is_none() {
            self.charge = Some(table::charge(Arc::new(self.memory.new_empty()))?);
        }
        let charge = self.charge.as_mut().expect("a shape owns its preparation budget");
        let recipe = match &declaration {
            Declaration::Storage(declared) => Recipe::Storage(Arc::new(compile_storage(
                declared,
                target,
                aligned,
                value_paths,
                removed,
                self.ss58,
                charge.split(0),
            )?)),
            Declaration::Body(declared) => {
                Recipe::Body(Arc::new(compile_body(declared, target, self.ss58, charge.split(0))?))
            }
        };
        charge
            .grow(2 * size_of::<Shape>())
            .map_err(StoreError::from)
            .map_err(external("history projection"))?;
        self.shapes.push(Shape {
            declaration,
            columns: columns.cloned(),
            removed,
            recipe: recipe.clone(),
        });
        Ok(recipe)
    }
}

fn compile_storage(
    declared: &storage::Declaration,
    target: &SchemaRef,
    aligned: Option<&storage::Aligned>,
    value_paths: Option<&[Vec<usize>]>,
    removed: bool,
    ss58: Option<shukuzo_core::ss58::Format>,
    mut charge: Charge,
) -> Result<DeclaredStorage> {
    let hashers = declared.hashers();
    let mut key_mask = vec![false; hashers.len()];
    let mut columns = Vec::with_capacity(target.fields().len());
    let mut decode_value = false;
    for field in target.fields() {
        let name = field.name().as_str();
        if let Some(index) = name.strip_prefix("key_").and_then(|part| part.parse::<usize>().ok()) {
            if let Some(slot) = key_mask.get_mut(index) {
                *slot = true;
            }
            columns.push(StorageColumn::Key(index));
        } else {
            match name {
                "block" => columns.push(StorageColumn::Block),
                "hashed" => columns.push(StorageColumn::Hashed),
                "value" => {
                    decode_value = !removed;
                    columns.push(StorageColumn::Value);
                }
                _ => {
                    return Err(DataFusionError::Internal(format!(
                        "unexpected storage column {name}"
                    )));
                }
            }
        }
    }
    let mut keys = Vec::with_capacity(hashers.len());
    for (position, &hasher) in hashers.iter().enumerate() {
        let key_tree =
            declared.storage().keys.get(position).expect("each hasher has a key declaration");
        let binding = declared.binding(key_tree)?;
        let program = if hasher.ends_with_key() && key_mask[position] {
            let col_name = format!("key_{position}");
            let selection = match aligned.and_then(|aligned| aligned.domain(&col_name)) {
                Some(domain) => domain.selection(),
                None => Selection::new(Arc::new(target.field_with_name(&col_name)?.clone())),
            }
            .with_ss58(ss58);
            Program::declared(&binding, &selection, &mut charge)
                .map_err(external("history projection"))?
        } else {
            Program::skip_declared(&binding, &mut charge).map_err(external("history projection"))?
        };
        keys.push(program);
    }
    let value_binding = declared.binding(&declared.storage().value)?;
    let value = if decode_value {
        let base_selection = match aligned.and_then(|aligned| aligned.domain("value")) {
            Some(domain) => {
                let selection = domain.selection();
                match value_paths {
                    Some(paths) => {
                        let borrowed: Vec<&[usize]> = paths.iter().map(Vec::as_slice).collect();
                        selection.project(&borrowed).map_err(external("history projection"))?
                    }
                    None => selection,
                }
            }
            None => {
                let mut selection =
                    Selection::new(Arc::new(target.field_with_name("value")?.clone()));
                selection.reserve(&[]);
                selection
            }
        }
        .with_ss58(ss58);
        Program::declared(&value_binding, &base_selection, &mut charge)
            .map_err(external("history projection"))?
    } else {
        Program::skip_declared(&value_binding, &mut charge)
            .map_err(external("history projection"))?
    };
    let limit = schema::batch_rows(target);
    Ok(DeclaredStorage {
        fields: Arc::clone(target),
        columns,
        hashers,
        key_mask,
        keys,
        value,
        decode_value,
        limit,
        _charge: charge,
    })
}

fn compile_body(
    declared: &storage::BodyDeclaration,
    target: &SchemaRef,
    ss58: Option<shukuzo_core::ss58::Format>,
    mut charge: Charge,
) -> Result<DeclaredBodyProjection> {
    let mut columns = Vec::with_capacity(target.fields().len());
    let mut value_field = None;
    for field in target.fields() {
        match field.name().as_str() {
            "index" => columns.push(BodyColumn::Index),
            "block" => columns.push(BodyColumn::Block),
            "hashed" => columns.push(BodyColumn::Hashed),
            "value" => {
                columns.push(BodyColumn::Value);
                value_field = Some(Arc::clone(field));
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "unexpected extrinsic column {other}"
                )));
            }
        }
    }
    let body = match value_field {
        Some(field) => match field.data_type() {
            DataType::Struct(members) => {
                let outer = [
                    declared.resolved.outer(shukuzo_core::schema::OuterEnum::Call).ok(),
                    declared.resolved.outer(shukuzo_core::schema::OuterEnum::Event).ok(),
                ];
                Some(
                    DeclaredBody::compile(
                        declared.envelope(),
                        outer,
                        members.clone(),
                        ss58,
                        &mut charge,
                    )
                    .map_err(external("history projection"))?,
                )
            }
            DataType::Null => None,
            _ => {
                return Err(DataFusionError::Internal(String::from(
                    "extrinsic value column is not a struct",
                )));
            }
        },
        None => None,
    };
    let limit = schema::batch_rows(target);
    Ok(DeclaredBodyProjection { fields: Arc::clone(target), columns, body, limit, _charge: charge })
}

impl DeclaredStorage {
    fn decode_versions(
        &self,
        rows: &[Version<'_>],
        entry: &Entry,
        decoding: &mut Decoding<'_>,
        out: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let prefix = entry_prefix(entry);
        if rows.iter().any(|row| !row.key.starts_with(prefix)) {
            return Err(external("history")(StoreError::UnexpectedKey));
        }
        let step = self.limit.min(decoding.batch_size.get());
        let mut admit = decoding.decoded.split(0);
        let mut at = 0;
        while at < rows.len() {
            let end = (at + step).min(rows.len());
            let slice = &rows[at..end];
            let mut window = admit.split(0);
            window
                .grow(slice.len() * (size_of::<&[u8]>() + size_of::<u32>() + 16))
                .map_err(StoreError::from)
                .map_err(external("history"))?;
            let mut value = if self.decode_value {
                Some(self.value.decoder(slice.len(), &mut window).map_err(external("history"))?)
            } else {
                None
            };
            let mut suffixes = Vec::with_capacity(slice.len());
            let mut blocks = Vec::with_capacity(slice.len());
            let mut hashed_flags = Vec::with_capacity(slice.len());
            for row in slice {
                let hashed = self.decode_row(
                    row,
                    &mut value,
                    decoding.errors.as_deref_mut(),
                    decoding.point_block,
                    &mut window,
                )?;
                suffixes.push(row.key.get(prefix.len()..).expect("checked entry prefix"));
                blocks.push(row.block);
                hashed_flags.push(hashed);
            }
            let decoded_value = value
                .map(|dec| dec.finish(&mut window))
                .transpose()
                .map_err(external("history"))?;
            let error_blocks: Vec<u32>;
            let key_errors = match decoding.errors.as_deref_mut() {
                Some(errors) => {
                    let error_slice = match decoding.point_block {
                        Some(block) => {
                            error_blocks = vec![block; blocks.len()];
                            error_blocks.as_slice()
                        }
                        None => blocks.as_slice(),
                    };
                    Some((error_slice, errors.as_resolver()))
                }
                None => None,
            };
            let keys = KeyBatch::selected_with(
                &self.keys,
                &self.hashers,
                &suffixes,
                Some(&self.key_mask),
                key_errors,
                &mut window,
            )
            .map_err(external("history"))?;
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
            for (position, &slot) in self.columns.iter().enumerate() {
                let mut col: ArrayRef = match slot {
                    StorageColumn::Key(index) => {
                        Arc::clone(keys.column(index).expect("a selected key has a column"))
                    }
                    StorageColumn::Block => Arc::new(UInt32Array::from(blocks.clone())),
                    StorageColumn::Hashed => Arc::new(BooleanArray::from(hashed_flags.clone())),
                    StorageColumn::Value => match &decoded_value {
                        Some(column) => Arc::clone(column.value()),
                        None => arrow::array::new_null_array(
                            self.fields.field(position).data_type(),
                            slice.len(),
                        ),
                    },
                };
                let target_field = self.fields.field(position);
                if col.data_type() != target_field.data_type() {
                    let bytes = schema::view_bytes(col.as_ref()).map_err(external("history"))?;
                    window.grow(bytes).map_err(StoreError::from).map_err(external("history"))?;
                    col = arrow::compute::cast(&col, target_field.data_type())?;
                }
                columns.push(col);
            }
            let batch = RecordBatch::try_new_with_options(
                Arc::clone(&self.fields),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(slice.len())),
            )?;
            out.push(schema::output::owned(batch, window).map_err(external("history"))?);
            at = end;
        }
        Ok(())
    }

    fn decode_row<'program, 'input>(
        &'program self,
        row: &Version<'input>,
        value: &mut Option<shukuzo_core::decode::program::Decoder<'program, 'input>>,
        errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        window: &mut Charge,
    ) -> Result<Option<bool>> {
        let Some(StorageBytes { hashed, mut bytes }) = row.value else {
            if let Some(decoder) = value {
                decoder.append_null(window).map_err(external("history"))?;
            }
            return Ok(None);
        };
        if let Some(decoder) = value.take() {
            let error_block = point_block.unwrap_or(row.block);
            let resolver = errors.map(|errors| (error_block, errors.as_resolver()));
            let (next, rest) =
                decoder.append_with(bytes, resolver, window).map_err(external("history"))?;
            bytes = rest;
            *value = Some(next);
        } else {
            self.value.pass(&mut bytes, &mut window.split(0)).map_err(external("history"))?;
        }
        if !bytes.is_empty() {
            return Err(external("history")(StoreError::UnexpectedBytes));
        }
        Ok(Some(hashed))
    }
}

struct BodyRow<'input> {
    index: Option<u32>,
    block: u32,
    hashed: Option<bool>,
    bytes: Option<&'input [u8]>,
}

impl DeclaredBodyProjection {
    fn decode_versions(
        &self,
        versions: &[Version<'_>],
        empty: Emptiness,
        batch_size: NonZeroUsize,
        errors: Option<&mut crate::errors::Errors>,
        admit: &mut Charge,
        out: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let mut parts: Vec<BodyRow<'_>> = Vec::new();
        for version in versions {
            let mut extrinsics = version.extrinsics().map_err(external("history"))?;
            while let Some(next) = extrinsics.next() {
                let next = next.map_err(external("history"))?;
                if next.ordinal.is_some() || empty == Emptiness::Kept {
                    parts.push(BodyRow {
                        index: next.ordinal,
                        block: version.block,
                        hashed: Some(next.hashed),
                        bytes: next.ordinal.map(|_| next.encoded),
                    });
                }
            }
        }
        self.emit_parts(&parts, batch_size, errors, admit, out)
    }

    fn decode_batch(
        &self,
        batch: &RecordBatch,
        batch_size: NonZeroUsize,
        errors: Option<&mut crate::errors::Errors>,
        admit: &mut Charge,
        out: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let indices = batch.column(0).as_primitive::<UInt32Type>();
        let blocks = batch.column(1).as_primitive::<UInt32Type>();
        let hashed = batch.column(2).as_boolean();
        let raw_values = batch.column(3).as_binary::<i32>();
        let mut parts = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            parts.push(BodyRow {
                index: (!indices.is_null(row)).then(|| indices.value(row)),
                block: blocks.value(row),
                hashed: (!hashed.is_null(row)).then(|| hashed.value(row)),
                bytes: (!raw_values.is_null(row)).then(|| raw_values.value(row)),
            });
        }
        self.emit_parts(&parts, batch_size, errors, admit, out)
    }

    fn emit_parts(
        &self,
        parts: &[BodyRow<'_>],
        batch_size: NonZeroUsize,
        mut errors: Option<&mut crate::errors::Errors>,
        admit: &mut Charge,
        out: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let step = self.limit.min(batch_size.get());
        let mut at = 0;
        while at < parts.len() {
            let end = (at + step).min(parts.len());
            let slice = &parts[at..end];
            let mut window = admit.split(0);
            let encoded: Vec<Option<&[u8]>> = slice.iter().map(|row| row.bytes).collect();
            let blocks: Vec<u32> = slice.iter().map(|row| row.block).collect();
            let body_errors =
                errors.as_deref_mut().map(|errors| (blocks.as_slice(), errors.as_resolver()));
            let decoded_value = match &self.body {
                Some(body) => Some(
                    body.decode_with(&encoded, body_errors, &mut window)
                        .map_err(StoreError::from)
                        .map_err(external("history"))?,
                ),
                None => None,
            };
            let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
            for (position, &slot) in self.columns.iter().enumerate() {
                let col: ArrayRef = match slot {
                    BodyColumn::Index => {
                        Arc::new(UInt32Array::from_iter(slice.iter().map(|row| row.index)))
                    }
                    BodyColumn::Block => {
                        Arc::new(UInt32Array::from_iter_values(slice.iter().map(|row| row.block)))
                    }
                    BodyColumn::Hashed => {
                        Arc::new(BooleanArray::from_iter(slice.iter().map(|row| row.hashed)))
                    }
                    BodyColumn::Value => match &decoded_value {
                        Some(array) => Arc::clone(array),
                        None => Arc::new(arrow::array::NullArray::new(slice.len())),
                    },
                };
                let target_field = self.fields.field(position);
                let col = if col.data_type() == target_field.data_type() {
                    col
                } else {
                    let bytes = schema::view_bytes(col.as_ref()).map_err(external("history"))?;
                    window.grow(bytes).map_err(StoreError::from).map_err(external("history"))?;
                    arrow::compute::cast(&col, target_field.data_type())?
                };
                columns.push(col);
            }
            let batch = RecordBatch::try_new_with_options(
                Arc::clone(&self.fields),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(slice.len())),
            )?;
            out.push(schema::output::owned(batch, window).map_err(external("history"))?);
            at = end;
        }
        Ok(())
    }
}

fn entry_prefix(entry: &Entry) -> &[u8] {
    match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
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
    let Some(typed) = typed else { return run(rows, entry, None, decoding, out) };
    if typed.runs.is_empty() {
        return run(rows, entry, Some((typed, &typed.declared)), decoding, out);
    }
    let mut rest = rows;
    while let Some(first) = rest.first() {
        let (selected, length) = run_rows(typed, first.block, rest.iter().map(|row| row.block))?;
        let Some((group, after)) = rest.split_at_checked(length) else {
            unreachable!("a run holds rows of the rest")
        };
        run(group, entry, Some((typed, &selected.declared)), decoding, out)?;
        rest = after;
    }
    Ok(())
}

/// Decodes `batch`, raw bodies held in `raw`, as a file's bodies decode: each run of its rows
/// under the declaration that types their blocks.
pub(crate) fn bodies(
    batch: RecordBatch,
    mut raw: Charge,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
) -> Result<Batches> {
    let mut batches = Vec::new();
    match typed {
        Some(typed) if !typed.runs.is_empty() => {
            let blocks = batch.column_by_name("block").expect("a body batch holds its blocks");
            let blocks = blocks.as_primitive::<UInt32Type>();
            let mut offset = 0;
            while let Some(&first) = blocks.values().get(offset) {
                let rest = blocks.values().iter().skip(offset).copied();
                let (selected, length) = run_rows(typed, first, rest)?;
                let rows = batch.slice(offset, length);
                let typing = Some((typed, &selected.declared));
                raw_batch(rows, raw.split(0), typing, decoding, &mut batches)?;
                offset += length;
            }
        }
        Some(typed) => {
            raw_batch(batch, raw, Some((typed, &typed.declared)), decoding, &mut batches)?;
        }
        None => raw_batch(batch, raw, None, decoding, &mut batches)?,
    }
    Ok(Box::new(batches.into_iter().map(Ok)))
}

/// Decodes rows that one schema types, or that no run divides.
fn run(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<(&Typed, &Declared)>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    if let Some((typed, declared)) = typed
        && let Some(storage) = declared.storage.as_ref()
    {
        return stored(rows, entry, (typed, declared), storage, decoding, out);
    }
    imported(rows, entry, typed, decoding, out)
}

/// The run that types a version of `block`.
fn run_of(typed: &Typed, block: u32) -> Result<usize> {
    // reason: the range's first run types a retained value written before the range.
    let found = typed.runs.partition_point(|run| *run.blocks.end() < block);
    if found == typed.runs.len() {
        return Err(after_range(block));
    }
    Ok(found)
}

/// The run that types `first`, and how many of `blocks`, which begin with it, it types.
fn run_rows(typed: &Typed, first: u32, blocks: impl Iterator<Item = u32>) -> Result<(&Run, usize)> {
    let index = run_of(typed, first)?;
    let Some(selected) = typed.runs.get(index) else {
        unreachable!("a run index comes from a position in the runs")
    };
    // reason: a run types the blocks after the previous run's end through its own.
    let previous = index.checked_sub(1).and_then(|previous| typed.runs.get(previous));
    let length = blocks
        .take_while(|&block| {
            block <= *selected.blocks.end()
                && previous.is_none_or(|previous| block > *previous.blocks.end())
        })
        .count();
    Ok((selected, length))
}

fn stored(
    rows: &[Version<'_>],
    entry: &Entry,
    typing: (&Typed, &Declared),
    storage: &Arc<storage::Declaration>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let (typed, declared) = typing;
    if typed.columns.as_ref().is_some_and(|columns| columns.is_empty()) {
        return push_counted(rows.len(), decoding, out);
    }
    if let Some(Recipe::Storage(projection)) = &declared.projection {
        return projection.decode_versions(rows, entry, decoding, out);
    }
    let charge = decoding.decoded.split(0);
    let projection = compile_storage(
        storage,
        decoding.fields,
        typed.aligned.as_deref(),
        None,
        typed.removed.is_some(),
        decoding.ss58,
        charge,
    )?;
    projection.decode_versions(rows, entry, decoding, out)
}

fn imported(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<(&Typed, &Declared)>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mode = if decoding.empty == Emptiness::Excluded {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    let columns = typed.and_then(|(typed, _)| typed.columns.as_ref());
    if columns.is_some_and(|columns| columns.is_empty()) {
        let count = shukuzo_store::import::count(entry, rows, mode).map_err(external("history"))?;
        return push_counted(count, decoding, out);
    }
    let mut raw = decoding.decoded.split(0);
    if let Some((_, declared)) = typed
        && let Some(Recipe::Body(projection)) = &declared.projection
    {
        return projection.decode_versions(
            rows,
            decoding.empty,
            decoding.batch_size,
            decoding.errors.as_deref_mut(),
            &mut raw,
            out,
        );
    }
    if let Some((_, declared)) = typed
        && let Some(extrinsics) = declared.extrinsics.as_ref()
    {
        let projection = compile_body(extrinsics, decoding.fields, decoding.ss58, raw.split(0))?;
        return projection.decode_versions(
            rows,
            decoding.empty,
            decoding.batch_size,
            decoding.errors.as_deref_mut(),
            &mut raw,
            out,
        );
    }
    let bytes = shukuzo_store::import::batch_bytes(entry, rows).map_err(external("history"))?;
    raw.grow(bytes).map_err(StoreError::from).map_err(external("history"))?;
    let keys = if decoding.fields.index_of("suffix").is_ok() {
        shukuzo_store::import::Keys::Suffix
    } else {
        shukuzo_store::import::Keys::Complete
    };
    let batch =
        shukuzo_store::import::batch(entry, rows, keys, mode).map_err(external("history"))?;
    raw_batch(batch, raw, typed, decoding, out)
}

/// Decodes `batch`, raw rows held in `raw`, into `out`: bodies under their declaration, any
/// other rows as stored.
fn raw_batch(
    batch: RecordBatch,
    mut raw: Charge,
    typed: Option<(&Typed, &Declared)>,
    decoding: &mut Decoding<'_>,
    out: &mut Vec<RecordBatch>,
) -> Result<()> {
    if let Some((_, declared)) = typed
        && let Some(extrinsics) = declared.extrinsics.as_ref()
    {
        if let Some(Recipe::Body(projection)) = &declared.projection {
            return projection.decode_batch(
                &batch,
                decoding.batch_size,
                decoding.errors.as_deref_mut(),
                &mut raw,
                out,
            );
        }
        let projection = compile_body(extrinsics, decoding.fields, decoding.ss58, raw.split(0))?;
        return projection.decode_batch(
            &batch,
            decoding.batch_size,
            decoding.errors.as_deref_mut(),
            &mut raw,
            out,
        );
    }
    push_sliced(&view(batch, decoding.fields, &mut raw)?, decoding.batch_size, out);
    Ok(())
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
        &RecordBatchOptions::new().with_row_count(Some(count)),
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
