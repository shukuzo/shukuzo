use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray as _, BooleanArray, RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datafusion::common::{DataFusionError, Result};
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::extrinsic::table::DeclaredBody;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::storage::KeyBatch;
use shukuzo_store::file::Version;
use shukuzo_store::{ReadView, StoreError, schema};

use crate::history::{Declared, Typed, native};
use crate::{error, table};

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
    pub value_literal: Option<&'shape dyn Array>,
    pub active: &'shape mut Option<Box<Recipe>>,
    pub paths: Option<&'shape [Vec<usize>]>,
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
    /// The pinned publication whose block clock supplies native `timestamp` columns.
    pub view: Option<&'shape ReadView>,
}

pub(crate) enum Recipe {
    Storage {
        declaration: Arc<crate::storage::Declaration>,
        removed: bool,
        projection: DeclaredStorage,
    },
    Body {
        blocks: core::ops::RangeInclusive<u32>,
        projection: DeclaredBodyProjection,
    },
}

impl Recipe {
    fn covers(&self, typed: &Typed, block: u32) -> bool {
        match (self, &typed.declared) {
            (Self::Storage { declaration, removed, projection: _ }, Declared::Storage(source)) => {
                Arc::ptr_eq(declaration, source) && typed.removed.is_some() == *removed
            }
            (Self::Body { blocks, projection: _ }, Declared::Bodies { source: _, calls: _ }) => {
                blocks.contains(&block)
            }
            (
                Self::Storage { declaration: _, removed: _, projection: _ },
                Declared::Bodies { source: _, calls: _ },
            )
            | (Self::Body { blocks: _, projection: _ }, Declared::Storage(_)) => false,
        }
    }

    fn open(typed: &Typed, block: u32, decoding: &mut Decoding<'_>) -> Result<Self> {
        let mut charge = decoding.decoded.split(0);
        match &typed.declared {
            Declared::Storage(storage) => {
                let removed = typed.removed.is_some();
                let projection = compile_storage(
                    storage,
                    decoding.fields,
                    &StorageOptions {
                        aligned: typed.aligned.as_deref(),
                        value_paths: decoding.paths,
                        removed,
                        ss58: decoding.ss58,
                        value_literal: decoding.value_literal,
                    },
                    charge,
                )?;
                Ok(Self::Storage { declaration: Arc::clone(storage), removed, projection })
            }
            Declared::Bodies { source, calls } => {
                let body = source.open(block, &mut charge)?;
                let blocks = body.blocks.clone();
                let projection = compile_body(
                    &body,
                    calls.as_ref(),
                    block,
                    decoding.fields,
                    decoding.ss58,
                    charge,
                )?;
                Ok(Self::Body { blocks, projection })
            }
        }
    }
}

impl Decoding<'_> {
    pub(crate) fn recipe(&mut self, typed: &Typed, block: u32) -> Result<Box<Recipe>> {
        if let Some(active) = self.active.take()
            && active.covers(typed, block)
        {
            return Ok(active);
        }
        Ok(Box::new(Recipe::open(typed, block, self)?))
    }
}

#[derive(Clone, Copy)]
enum StorageColumn {
    Key(usize),
    Block,
    Timestamp,
    Value,
}

const _: () = assert!(
    size_of::<StorageColumn>() == 2 * size_of::<usize>(),
    "a storage column holds its discriminant and a key position",
);

pub(crate) struct DeclaredStorage {
    fields: SchemaRef,
    columns: Vec<StorageColumn>,
    hashers: Vec<StorageHasher>,
    key_mask: Vec<bool>,
    keys: Vec<Program>,
    value: Program,
    value_equals: Option<Vec<u8>>,
    decode_value: bool,
    limit: usize,
    #[expect(dead_code, reason = "holds the storage programs against the query budget")]
    charge: Charge,
}

#[derive(Clone, Copy)]
enum BodyColumn {
    Index,
    Block,
    Timestamp,
    Hashed,
    Value,
}

const _: () = assert!(size_of::<BodyColumn>() == 1, "one byte per projected body column");

pub(crate) struct DeclaredBodyProjection {
    fields: SchemaRef,
    columns: Vec<BodyColumn>,
    calls: Option<Box<crate::calls::Source>>,
    body: Option<DeclaredBody>,
    limit: usize,
    #[expect(dead_code, reason = "holds the body programs against the query budget")]
    charge: Charge,
}

struct StorageOptions<'shape> {
    aligned: Option<&'shape crate::storage::Aligned>,
    value_paths: Option<&'shape [Vec<usize>]>,
    removed: bool,
    ss58: Option<shukuzo_core::ss58::Format>,
    value_literal: Option<&'shape dyn Array>,
}

fn compile_storage(
    declared: &crate::storage::Declaration,
    target: &SchemaRef,
    options: &StorageOptions<'_>,
    mut charge: Charge,
) -> Result<DeclaredStorage> {
    let StorageOptions { aligned, value_paths: _, removed, ss58, value_literal } = *options;
    let hashers = declared.hashers();
    let mut key_mask = vec![false; hashers.len()];
    let mut columns = Vec::with_capacity(target.fields().len());
    let mut value_field = None;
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
                "timestamp" => columns.push(StorageColumn::Timestamp),
                "value" => {
                    value_field = Some(field);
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
    // reason: key_mask has one slot per hasher.
    for (position, (&hasher, &selected)) in hashers.iter().zip(&key_mask).enumerate() {
        let key_tree =
            declared.storage().keys.get(position).expect("each hasher has a key declaration");
        let binding = declared.binding(key_tree)?;
        let program = if hasher.ends_with_key() && selected {
            let col_name = format!("key_{position}");
            let selection = match aligned.and_then(|aligned| aligned.domain(&col_name)) {
                Some(domain) => domain.selection(),
                None => Selection::new(Arc::new(target.field_with_name(&col_name)?.clone())),
            }
            .with_ss58(ss58);
            Program::declared(&binding, &selection, &mut charge)
                .map_err(error::external("history projection"))?
        } else {
            Program::skip_declared(&binding, &mut charge)
                .map_err(error::external("history projection"))?
        };
        keys.push(program);
    }
    let value_binding = declared.binding(&declared.storage().value)?;
    let value_field = value_field.filter(|_| !removed);
    let value = compile_value(&value_binding, value_field, options, &mut charge)?;
    let value_equals = match value_literal {
        Some(literal) if !removed => {
            encode_value_literal(&value_binding, aligned, literal, ss58, &mut charge)?
        }
        Some(_) | None => None,
    };
    let limit = schema::batch_rows(target);
    Ok(DeclaredStorage {
        fields: Arc::clone(target),
        columns,
        hashers,
        key_mask,
        keys,
        value,
        value_equals,
        decode_value: value_field.is_some(),
        limit,
        charge,
    })
}

fn compile_value(
    binding: &Binding<'_>,
    field: Option<&arrow::datatypes::FieldRef>,
    options: &StorageOptions<'_>,
    charge: &mut Charge,
) -> Result<Program> {
    let Some(field) = field else {
        return Program::skip_declared(binding, charge)
            .map_err(error::external("history projection"));
    };
    let selection = match options.aligned.and_then(|aligned| aligned.domain("value")) {
        Some(domain) => {
            let selection = domain.selection();
            match options.value_paths {
                Some(paths) => {
                    let borrowed: Vec<&[usize]> = paths.iter().map(Vec::as_slice).collect();
                    selection.project(&borrowed).map_err(error::external("history projection"))?
                }
                None => selection,
            }
        }
        None => {
            let mut selection = Selection::new(Arc::clone(field));
            selection.reserve(&[]);
            selection
        }
    }
    .with_ss58(options.ss58);
    Program::declared(binding, &selection, charge).map_err(error::external("history projection"))
}

fn encode_value_literal(
    binding: &Binding<'_>,
    aligned: Option<&crate::storage::Aligned>,
    literal: &dyn Array,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) -> Result<Option<Vec<u8>>> {
    let Some(aligned_domain) = aligned.and_then(|aligned| aligned.domain("value")) else {
        return Ok(None);
    };
    let mut scratch = charge.split(0);
    let declaration = shukuzo_core::schema::alignment::Declaration::bound_reserved(
        "value",
        binding,
        &mut scratch,
    )
    .map_err(error::external("history projection"))?;
    let run_domain = shukuzo_core::schema::alignment::Domain::new_charged(
        core::slice::from_ref(&declaration),
        &mut scratch,
    )
    .map_err(error::external("history projection"))?;
    if !aligned_domain.same_encoding(&run_domain) {
        return Ok(None);
    }
    match declaration.native_literal(literal, 0, ss58, charge) {
        Ok(encoded) => Ok(encoded),
        Err(shukuzo_core::schema::alignment::AlignmentError::InvalidAccount {
            text: _,
            error: _,
            format: _,
        }) => Ok(None),
        Err(failure) => Err(error::external("history projection")(failure)),
    }
}

fn compile_body(
    declared: &Arc<crate::storage::BodyDeclaration>,
    read: Option<&Arc<crate::calls::Read>>,
    block: u32,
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
            "timestamp" => columns.push(BodyColumn::Timestamp),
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
    let mut calls = None;
    let body = match value_field {
        Some(field) => {
            let datatype = field.data_type();
            if let DataType::Struct(members) = datatype {
                let fields = if let Some(read) = read
                    && members.find("call").is_some()
                {
                    let source = crate::calls::Source::open(
                        read,
                        Arc::clone(declared),
                        members.clone(),
                        block,
                        &mut charge,
                    )?;
                    let wire = source.wire();
                    calls = Some(Box::new(source));
                    wire
                } else {
                    members.clone()
                };
                let outer = [
                    declared.resolved.outer(shukuzo_core::schema::OuterEnum::Call).ok(),
                    declared.resolved.outer(shukuzo_core::schema::OuterEnum::Event).ok(),
                ];
                Some(
                    DeclaredBody::compile(declared.envelope(), outer, fields, ss58, &mut charge)
                        .map_err(error::external("history projection"))?,
                )
            } else if matches!(datatype, DataType::Null) {
                None
            } else {
                return Err(DataFusionError::Internal(String::from(
                    "extrinsic value column is not a struct",
                )));
            }
        }
        None => None,
    };
    let limit = schema::batch_rows(target);
    Ok(DeclaredBodyProjection { fields: Arc::clone(target), columns, calls, body, limit, charge })
}

fn chunk_end<T, F: Fn(&T) -> usize>(rows: &[T], at: usize, step: usize, bytes_of: F) -> usize {
    let limit = (at + step).min(rows.len());
    let mut end = at;
    let mut bytes: usize = 0;
    // Bound: advances `end` across the finite slice up to `limit` or `table::BATCH_BYTES`.
    while end < limit {
        let Some(row) = rows.get(end) else { break };
        let row_bytes = bytes_of(row);
        if end > at && bytes.saturating_add(row_bytes) > table::BATCH_BYTES {
            break;
        }
        bytes = bytes.saturating_add(row_bytes);
        end += 1;
        if bytes >= table::BATCH_BYTES {
            break;
        }
    }
    end
}

pub(crate) fn timestamp_column(
    view: Option<&ReadView>,
    blocks: &[u32],
    admit: &mut Charge,
) -> Result<ArrayRef> {
    let Some(view) = view else {
        return Err(DataFusionError::Internal(String::from(
            "timestamp column requested without a read view",
        )));
    };
    let bytes = blocks.len().saturating_mul(size_of::<i64>() + 1);
    admit.grow(bytes).map_err(StoreError::from).map_err(error::external("timestamp"))?;
    let clock = view.clock().map_err(error::external("timestamp"))?;
    crate::block::time::array(clock.as_ref(), blocks.len(), blocks.iter().copied().map(Some))
        .map_err(error::external("timestamp"))
}

impl DeclaredStorage {
    pub(crate) const fn value(&self) -> &Program {
        &self.value
    }

    fn decode_versions(
        &self,
        rows: &[Version<'_>],
        entry: &Entry,
        decoding: &mut Decoding<'_>,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let prefix = entry_prefix(entry);
        if rows.iter().any(|row| !row.key.starts_with(prefix)) {
            return Err(error::external("history")(StoreError::UnexpectedKey));
        }
        let step = self.limit.min(decoding.batch_size.get());
        let mut admit = decoding.decoded.split(0);
        let mut matched = Vec::new();
        let mut filter_charge = admit.split(0);
        // The runtime's encoder is the only writer and gives one encoding per value of a type;
        // `value_equals` is built under the declared type the rows decode with, or absent.
        let rows = match self.value_equals.as_deref() {
            Some(expected) => {
                let count = rows
                    .iter()
                    .filter(|row| row.value.is_some_and(|value| value.bytes == expected))
                    .count();
                if count == 0 {
                    return Ok(());
                }
                filter_charge
                    .reserve(&mut matched, count)
                    .map_err(StoreError::from)
                    .map_err(error::external("history"))?;
                matched.extend(
                    rows.iter()
                        .copied()
                        .filter(|row| row.value.is_some_and(|value| value.bytes == expected)),
                );
                matched.as_slice()
            }
            None => rows,
        };
        let mut at = 0;
        // Bound: each pass advances `at` by at least one row until `at == rows.len()`.
        while at < rows.len() {
            let end = chunk_end(rows, at, step, |row| {
                row.key.len().saturating_add(match row.value {
                    Some(value) => value.bytes.len(),
                    None => 0,
                })
            });
            let slice = rows.get(at..end).expect("chunk bounds lie within storage versions");
            let batch = self.decode_chunk(
                slice,
                prefix,
                decoding.errors.as_deref_mut(),
                decoding.point_block,
                decoding.view,
                &mut admit,
            )?;
            output.push(batch);
            at = end;
        }
        Ok(())
    }

    fn decode_chunk(
        &self,
        slice: &[Version<'_>],
        prefix: &[u8],
        mut errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        view: Option<&ReadView>,
        admit: &mut Charge,
    ) -> Result<RecordBatch> {
        let mut window = admit.split(0);
        let row_overhead = size_of::<&[u8]>() + size_of::<u32>() + size_of::<usize>();
        window
            .grow(slice.len() * row_overhead)
            .map_err(StoreError::from)
            .map_err(error::external("history"))?;
        let mut value = if self.decode_value {
            Some(
                self.value()
                    .decoder(slice.len(), &mut window)
                    .map_err(error::external("history"))?,
            )
        } else {
            None
        };
        let mut suffixes = Vec::with_capacity(slice.len());
        let mut blocks = Vec::with_capacity(slice.len());
        for row in slice {
            self.decode_row(row, &mut value, errors.as_deref_mut(), point_block, &mut window)?;
            suffixes.push(
                row.key.get(prefix.len()..).expect("each row starts with the checked entry prefix"),
            );
            blocks.push(row.block);
        }
        let decoded_value = value
            .map(|dec| dec.finish(&mut window))
            .transpose()
            .map_err(error::external("history"))?;
        let keys = self.decode_keys(&suffixes, &blocks, errors, point_block, &mut window)?;
        let columns = self.assemble_columns(
            &keys,
            &blocks,
            decoded_value.as_ref().map(shukuzo_core::decode::Column::value),
            view,
            &mut window,
        )?;
        let batch = RecordBatch::try_new_with_options(
            Arc::clone(&self.fields),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(slice.len())),
        )?;
        schema::output::owned(batch, window).map_err(error::external("history"))
    }

    fn decode_row<'program, 'input>(
        &'program self,
        row: &Version<'input>,
        value: &mut Option<shukuzo_core::decode::program::Decoder<'program, 'input>>,
        errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        window: &mut Charge,
    ) -> Result<()> {
        let Some(StorageBytes { hashed: _, mut bytes }) = row.value else {
            if let Some(decoder) = value {
                decoder.append_null(window).map_err(error::external("history"))?;
            }
            return Ok(());
        };
        if let Some(decoder) = value.take() {
            let error_block = point_block.unwrap_or(row.block);
            let resolver = errors.map(|errors| (error_block, errors.as_resolver()));
            let (next, rest) =
                decoder.append_with(bytes, resolver, window).map_err(error::external("history"))?;
            bytes = rest;
            *value = Some(next);
        } else {
            self.value()
                .pass(&mut bytes, &mut window.split(0))
                .map_err(error::external("history"))?;
        }
        if !bytes.is_empty() {
            return Err(error::external("history")(StoreError::UnexpectedBytes));
        }
        Ok(())
    }

    fn decode_keys(
        &self,
        suffixes: &[&[u8]],
        blocks: &[u32],
        errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        window: &mut Charge,
    ) -> Result<KeyBatch<'_>> {
        let error_blocks: Vec<u32>;
        let key_errors = match errors {
            Some(errors) => {
                let slice = match point_block {
                    Some(block) => {
                        error_blocks = vec![block; blocks.len()];
                        error_blocks.as_slice()
                    }
                    None => blocks,
                };
                Some((slice, errors.as_resolver()))
            }
            None => None,
        };
        KeyBatch::selected_with(
            &self.keys,
            &self.hashers,
            suffixes,
            Some(&self.key_mask),
            key_errors,
            window,
        )
        .map_err(error::external("history"))
    }

    fn assemble_columns(
        &self,
        keys: &KeyBatch<'_>,
        blocks: &[u32],
        decoded_value: Option<&ArrayRef>,
        view: Option<&ReadView>,
        window: &mut Charge,
    ) -> Result<Vec<ArrayRef>> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (position, &slot) in self.columns.iter().enumerate() {
            let mut col: ArrayRef = match slot {
                StorageColumn::Key(index) => {
                    Arc::clone(keys.column(index).expect("a selected key has a column"))
                }
                StorageColumn::Block => Arc::new(UInt32Array::from(Vec::from(blocks))),
                StorageColumn::Timestamp => timestamp_column(view, blocks, window)?,
                StorageColumn::Value => match decoded_value {
                    Some(column) => Arc::clone(column),
                    None => arrow::array::new_null_array(
                        self.fields.field(position).data_type(),
                        blocks.len(),
                    ),
                },
            };
            let target_field = self.fields.field(position);
            if col.data_type() != target_field.data_type() {
                let bytes = schema::view_bytes(col.as_ref()).map_err(error::external("history"))?;
                window.grow(bytes).map_err(StoreError::from).map_err(error::external("history"))?;
                col = arrow::compute::cast(&col, target_field.data_type())?;
            }
            columns.push(col);
        }
        Ok(columns)
    }
}

struct BodyRow<'input> {
    index: Option<u32>,
    block: u32,
    hashed: Option<bool>,
    bytes: Option<&'input [u8]>,
}

impl DeclaredBodyProjection {
    #[expect(
        clippy::too_many_arguments,
        reason = "decodes body versions with emptiness mode, error resolver, clock view and memory charge"
    )]
    fn decode_versions(
        &mut self,
        versions: &[Version<'_>],
        empty: Emptiness,
        batch_size: NonZeroUsize,
        errors: Option<&mut crate::errors::Errors>,
        view: Option<&ReadView>,
        admit: &mut Charge,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let mut parts: Vec<BodyRow<'_>> = Vec::new();
        for version in versions {
            let extrinsics = version.extrinsics().map_err(error::external("history"))?;
            // Bound: each pass consumes one extrinsic entry from the block's finite body vector.
            for next in extrinsics {
                let next = next.map_err(error::external("history"))?;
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
        self.emit_parts(&parts, batch_size, errors, view, admit, output)
    }

    fn decode_batch(
        &mut self,
        batch: &RecordBatch,
        batch_size: NonZeroUsize,
        errors: Option<&mut crate::errors::Errors>,
        view: Option<&ReadView>,
        admit: &mut Charge,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let indices = batch.column(0).as_primitive::<UInt32Type>();
        let blocks = batch.column(1).as_primitive::<UInt32Type>();
        let hashed = batch.column(2).as_boolean();
        let raw_values = batch.column(3).as_binary::<i32>();
        let mut parts = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            parts.push(BodyRow {
                index: if indices.is_null(row) { None } else { Some(indices.value(row)) },
                block: blocks.value(row),
                hashed: if hashed.is_null(row) { None } else { Some(hashed.value(row)) },
                bytes: if raw_values.is_null(row) { None } else { Some(raw_values.value(row)) },
            });
        }
        self.emit_parts(&parts, batch_size, errors, view, admit, output)
    }

    fn emit_parts(
        &mut self,
        parts: &[BodyRow<'_>],
        batch_size: NonZeroUsize,
        mut errors: Option<&mut crate::errors::Errors>,
        view: Option<&ReadView>,
        admit: &mut Charge,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let step = self.limit.min(batch_size.get());
        let mut at = 0;
        // Bound: each pass advances `at` by at least one row until `at == parts.len()`.
        while at < parts.len() {
            let end = chunk_end(parts, at, step, |row| match row.bytes {
                Some(bytes) => bytes.len(),
                None => 0,
            });
            let slice = parts.get(at..end).expect("chunk bounds lie within body rows");
            let mut window = admit.split(0);
            let encoded: Vec<Option<&[u8]>> = slice.iter().map(|row| row.bytes).collect();
            let blocks: Vec<u32> = slice.iter().map(|row| row.block).collect();
            let body_errors =
                errors.as_deref_mut().map(|errors| (blocks.as_slice(), errors.as_resolver()));
            let decoded_value = match &self.body {
                Some(body) => {
                    let value = body
                        .decode_with(&encoded, body_errors, &mut window)
                        .map_err(StoreError::from)
                        .map_err(error::external("history"))?;
                    Some(match &mut self.calls {
                        Some(calls) => calls.expand(&blocks, &value, &mut window)?,
                        None => value,
                    })
                }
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
                    BodyColumn::Timestamp => timestamp_column(view, &blocks, &mut window)?,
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
                    let bytes =
                        schema::view_bytes(col.as_ref()).map_err(error::external("history"))?;
                    window
                        .grow(bytes)
                        .map_err(StoreError::from)
                        .map_err(error::external("history"))?;
                    arrow::compute::cast(&col, target_field.data_type())?
                };
                columns.push(col);
            }
            let batch = RecordBatch::try_new_with_options(
                Arc::clone(&self.fields),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(slice.len())),
            )?;
            output.push(schema::output::owned(batch, window).map_err(error::external("history"))?);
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
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let Some(typed) = typed else { return imported(rows, entry, decoding, output) };
    if decoding.fields.fields().is_empty() {
        if matches!(typed.declared, Declared::Storage(_)) {
            return push_counted(rows.len(), decoding, output);
        }
        return imported(rows, entry, decoding, output);
    }
    let mut rest = rows;
    // Bound: each pass consumes the next nonempty run of versions.
    while let Some(first) = rest.first() {
        let mut recipe = decoding.recipe(typed, first.block)?;
        let count = match recipe.as_ref() {
            Recipe::Body { blocks, projection: _ } => {
                rest.iter().take_while(|row| blocks.contains(&row.block)).count()
            }
            Recipe::Storage { declaration: _, removed: _, projection: _ } => rest.len(),
        };
        let (group, after) =
            rest.split_at_checked(count).expect("the run lies within the versions");
        match recipe.as_mut() {
            Recipe::Storage { declaration: _, removed: _, projection } => {
                projection.decode_versions(group, entry, decoding, output)?
            }
            Recipe::Body { blocks: _, projection } => projection.decode_versions(
                group,
                decoding.empty,
                decoding.batch_size,
                decoding.errors.as_deref_mut(),
                decoding.view,
                &mut decoding.decoded.split(0),
                output,
            )?,
        }
        *decoding.active = Some(recipe);
        rest = after;
    }
    Ok(())
}

/// Decodes the runs of bodies a signer's postings named.
pub(crate) fn bodies(
    batch: RecordBatch,
    mut raw: Charge,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
) -> Result<Batches> {
    let mut batches = Vec::new();
    if let Some(typed) = typed {
        let numbers = batch
            .column_by_name("block")
            .expect("a body batch holds its blocks")
            .as_primitive::<UInt32Type>();
        let mut offset = 0;
        // Bound: each pass consumes one nonempty run from the batch.
        while let Some(&first) = numbers.values().get(offset) {
            let mut recipe = decoding.recipe(typed, first)?;
            let Recipe::Body { blocks, projection } = recipe.as_mut() else {
                unreachable!("a signer indexes bodies")
            };
            let length = numbers
                .values()
                .iter()
                .skip(offset)
                .take_while(|block| blocks.contains(*block))
                .count();
            projection.decode_batch(
                &batch.slice(offset, length),
                decoding.batch_size,
                decoding.errors.as_deref_mut(),
                decoding.view,
                &mut raw.split(0),
                &mut batches,
            )?;
            *decoding.active = Some(recipe);
            offset += length;
        }
    } else {
        raw_batch(batch, raw, decoding, &mut batches)?;
    }
    Ok(Box::new(batches.into_iter().map(Ok)))
}

fn imported(
    rows: &[Version<'_>],
    entry: &Entry,
    decoding: &mut Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mode = if decoding.empty == Emptiness::Excluded {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    if decoding.fields.fields().is_empty() {
        let count =
            shukuzo_store::import::count(entry, rows, mode).map_err(error::external("history"))?;
        return push_counted(count, decoding, output);
    }
    let mut raw = decoding.decoded.split(0);
    let bytes =
        shukuzo_store::import::batch_bytes(entry, rows).map_err(error::external("history"))?;
    raw.grow(bytes).map_err(StoreError::from).map_err(error::external("history"))?;
    let keys = if decoding.fields.index_of("suffix").is_ok() {
        shukuzo_store::import::Keys::Suffix
    } else {
        shukuzo_store::import::Keys::Complete
    };
    let batch = shukuzo_store::import::batch(entry, rows, keys, mode)
        .map_err(error::external("history"))?;
    raw_batch(batch, raw, decoding, output)
}

fn raw_batch(
    batch: RecordBatch,
    mut raw: Charge,
    decoding: &Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let batch = attach_raw_timestamp(batch, decoding.fields, decoding.view, &mut raw)?;
    push_sliced(&view(batch, decoding.fields, &mut raw)?, decoding.batch_size, output);
    Ok(())
}

fn attach_raw_timestamp(
    batch: RecordBatch,
    fields: &SchemaRef,
    view: Option<&ReadView>,
    charge: &mut Charge,
) -> Result<RecordBatch> {
    let Ok(time_index) = fields.index_of("timestamp") else { return Ok(batch) };
    if batch.schema().index_of("timestamp").is_ok() {
        return Ok(batch);
    }
    let block_index = batch.schema().index_of("block")?;
    let blocks = batch.column(block_index).as_primitive::<UInt32Type>();
    let timestamp = match view {
        Some(view) => timestamp_column(Some(view), blocks.values(), charge)?,
        None => {
            arrow::array::new_null_array(fields.field(time_index).data_type(), batch.num_rows())
        }
    };
    let (schema, mut columns, rows) = batch.into_parts();
    let mut new_fields = Vec::from(schema.fields().as_ref());
    #[expect(clippy::disallowed_methods, reason = "time_index comes from the target schema")]
    new_fields.insert(time_index, Arc::new(fields.field(time_index).clone()));
    #[expect(clippy::disallowed_methods, reason = "time_index comes from the target schema")]
    columns.insert(time_index, timestamp);
    Ok(RecordBatch::try_new_with_options(
        Arc::new(arrow::datatypes::Schema::new_with_metadata(
            new_fields,
            schema.metadata().clone(),
        )),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )?)
}

fn push_sliced(batch: &RecordBatch, batch_size: NonZeroUsize, output: &mut Vec<RecordBatch>) {
    let mut offset = 0;
    // Bound: each slice advances by at least one row until the batch is exhausted.
    while let Some(rows) = slice(batch, &mut offset, batch_size) {
        output.push(rows);
    }
}

fn push_counted(
    count: usize,
    decoding: &Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    for batch in counted(count, Arc::clone(decoding.fields), decoding.batch_size) {
        output.push(batch?);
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
        let bytes = schema::view_bytes(column.as_ref()).map_err(error::external("history"))?;
        let total = converted.checked_add(bytes);
        let Some(total) = total else { return Err(native::exhausted("history view overflow")) };
        converted = total;
    }
    charge.grow(converted).map_err(StoreError::from).map_err(error::external("history"))?;
    let view = table::view(&batch, fields)?;
    drop(batch);
    let held = charge.bytes();
    schema::output::owned(view, charge.split(held)).map_err(error::external("history"))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) const fn body(projection: &DeclaredBodyProjection) -> Option<&DeclaredBody> {
        projection.body.as_ref()
    }
}
