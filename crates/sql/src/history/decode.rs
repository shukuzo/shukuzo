use core::num::NonZeroUsize;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray as _, BinaryViewArray, BooleanArray, FixedSizeBinaryBuilder,
    RecordBatch, RecordBatchOptions, UInt32Array,
};
use arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datafusion::common::{DataFusionError, Result};
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::Program;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::extrinsic::table::DeclaredBody;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::{Entry, StorageBytes};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::storage::KeyBatch;
use shukuzo_store::file::Version;
use shukuzo_store::import::Direction;
use shukuzo_store::{ReadView, StoreError, code, schema};

use crate::history::{Declared, Typed};
use crate::{calls, error, table};

pub(crate) type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// What the decoders of one input's rows share: the relation they fill and the memory they charge.
pub(crate) struct Decoding<'shape> {
    pub scan: Option<&'shape crate::history::Scan>,
    pub active: &'shape mut Option<Box<Recipe>>,
    pub paths: Option<&'shape [Vec<usize>]>,
    /// The relation's fields.
    pub fields: &'shape SchemaRef,
    /// The reservation of the decoded batches, shared with the scan's output.
    pub decoded: Charge,
    /// The most rows in one batch.
    pub batch_size: NonZeroUsize,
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
        blocks: core::ops::RangeInclusive<u32>,
        declaration: Arc<crate::storage::Declaration>,
        removed: bool,
        projection: DeclaredStorage,
        condition: Option<Box<DeclaredStorage>>,
    },
    Body {
        blocks: core::ops::RangeInclusive<u32>,
        projection: DeclaredBodyProjection,
    },
}

impl Recipe {
    fn covers(&self, typed: &Typed, block: u32) -> bool {
        match (self, &typed.declared) {
            (
                Self::Storage { blocks, declaration, removed, projection: _, condition: _ },
                Declared::Storage(source),
            ) => {
                blocks.contains(&block)
                    && Arc::ptr_eq(declaration, source)
                    && typed.removed.is_some() == *removed
            }
            (Self::Body { blocks, projection: _ }, Declared::Bodies { source: _, calls: _ }) => {
                blocks.contains(&block)
            }
            (
                Self::Storage {
                    blocks: _,
                    declaration: _,
                    removed: _,
                    projection: _,
                    condition: _,
                },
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
                let view = decoding.view.expect("a storage read pins a publication");
                let at = if removed { storage.first } else { block };
                let mut scratch = charge.split(0);
                let span = crate::storage::readable(view, &storage.name, at, &mut scratch)?;
                let blocks = if removed { 0..=u32::MAX } else { span };
                let predicate = decoding.scan.and_then(|scan| scan.predicate.as_ref());
                let entry = storage.wire();
                let mut trees: Vec<&Tree> = entry.root.keys.iter().collect();
                if !removed
                    && (decoding.fields.fields().find("value").is_some()
                        || predicate
                            .is_some_and(|filter| filter.schema.fields().find("value").is_some()))
                {
                    trees.push(&entry.root.value);
                }
                let (_, loaded) = crate::storage::outers(
                    view,
                    code::state(at).0,
                    &trees,
                    &entry.definitions,
                    "declarations",
                    &mut scratch,
                )?;
                let outer = loaded.each_ref().map(Option::as_ref);
                let options = StorageOptions {
                    aligned: typed.aligned.as_deref(),
                    value_paths: decoding.paths,
                    removed,
                    ss58: decoding.ss58,
                    value_literal: decoding.scan.and_then(|scan| scan.value_literal.as_deref()),
                };
                let condition = if let Some(predicate) = predicate {
                    let filter = StorageOptions {
                        aligned: typed.aligned.as_deref(),
                        value_paths: predicate.paths.as_deref(),
                        removed,
                        ss58: decoding.ss58,
                        value_literal: None,
                    };
                    Some(Box::new(compile_storage(
                        entry,
                        outer,
                        &predicate.schema,
                        &filter,
                        charge.split(0),
                    )?))
                } else {
                    None
                };
                let projection = compile_storage(entry, outer, decoding.fields, &options, charge)?;
                let declaration = Arc::clone(storage);
                Ok(Self::Storage { blocks, declaration, removed, projection, condition })
            }
            Declared::Bodies { source, calls } => {
                let body = source.open(block, &mut charge)?;
                let blocks = body.blocks.clone();
                let projection = compile_body(&body, calls.as_deref(), block, decoding, charge)?;
                Ok(Self::Body { blocks, projection })
            }
        }
    }
}

impl Decoding<'_> {
    pub(crate) fn recipe(&mut self, typed: &Typed, block: u32) -> Result<Box<Recipe>> {
        let block = self.point_block.unwrap_or(block);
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
    value: Option<Program>,
    value_equals: Option<Vec<u8>>,
    limit: usize,
    #[expect(dead_code, reason = "holds the storage programs against the query budget")]
    charge: Charge,
}

#[derive(Default)]
pub(crate) struct DeclaredBodyProjection {
    body: Option<DeclaredBody>,
    condition: Option<DeclaredBody>,
    calls: Option<Box<calls::Source>>,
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

type OuterRef<'outer> = Option<&'outer Stored>;

fn compile_keys(
    entry: &shukuzo_core::schema::declaration::Wire<code::declared::Storage>,
    outer: [OuterRef<'_>; 2],
    target: &SchemaRef,
    options: &StorageOptions<'_>,
    hashers: &[StorageHasher],
    key_mask: &[bool],
    charge: &mut Charge,
) -> Result<Vec<Program>> {
    let mut keys = Vec::with_capacity(hashers.len());
    // reason: key_mask has one slot per hasher.
    for (position, (&hasher, &selected)) in hashers.iter().zip(key_mask).enumerate() {
        let tree = entry.root.keys.get(position).expect("each hasher has a key declaration");
        let binding = Binding { tree, definitions: &entry.definitions, outer };
        let program = if hasher.ends_with_key() && selected {
            let col_name = format!("key_{position}");
            let selection = match options.aligned.and_then(|aligned| aligned.domain(&col_name)) {
                Some(domain) => domain.selection(),
                None => Selection::new(Arc::new(target.field_with_name(&col_name)?.clone())),
            }
            .with_ss58(options.ss58);
            Program::declared(&binding, &selection, charge)
        } else {
            Program::skip_declared(&binding, charge)
        }
        .map_err(error::external("history projection"))?;
        keys.push(program);
    }
    Ok(keys)
}

fn compile_storage(
    entry: &shukuzo_core::schema::declaration::Wire<code::declared::Storage>,
    outer: [OuterRef<'_>; 2],
    target: &SchemaRef,
    options: &StorageOptions<'_>,
    mut charge: Charge,
) -> Result<DeclaredStorage> {
    let StorageOptions { aligned, value_paths: _, removed, ss58, value_literal } = *options;
    let hashers: Vec<_> = entry.root.hashers().collect();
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
    let keys = compile_keys(entry, outer, target, options, &hashers, &key_mask, &mut charge)?;
    let value_field = value_field.filter(|_| !removed);
    let value = match value_field {
        Some(field) => Some(compile_value(entry, outer, field, options, &mut charge)?),
        None => None,
    };
    let value_equals = match value_literal {
        Some(literal) if !removed => {
            encode_value_literal(&entry.root.value, aligned, literal, ss58, &mut charge)?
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
        limit,
        charge,
    })
}

fn compile_value(
    entry: &shukuzo_core::schema::declaration::Wire<code::declared::Storage>,
    outer: [OuterRef<'_>; 2],
    field: &arrow::datatypes::FieldRef,
    options: &StorageOptions<'_>,
    charge: &mut Charge,
) -> Result<Program> {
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
    let binding = Binding { tree: &entry.root.value, definitions: &entry.definitions, outer };
    Program::declared(&binding, &selection, charge).map_err(error::external("history projection"))
}

fn encode_value_literal(
    tree: &Tree,
    aligned: Option<&crate::storage::Aligned>,
    literal: &dyn Array,
    ss58: Option<shukuzo_core::ss58::Format>,
    charge: &mut Charge,
) -> Result<Option<Vec<u8>>> {
    let Some(aligned_domain) = aligned.and_then(|aligned| aligned.domain("value")) else {
        return Ok(None);
    };
    let mut scratch = charge.split(0);
    let mut declaration =
        shukuzo_core::schema::alignment::Shape::bound_reserved("value", tree, &mut scratch)
            .map_err(error::external("history projection"))?;
    if !aligned_domain.shape().same_encoding(&declaration) {
        // An added member changes the aligned key. Its SQL type changes only when an
        // option needs a tag to distinguish None from an absent member.
        let (field, _owner) =
            declaration.argument().map_err(error::external("history projection"))?;
        if field.data_type() != aligned_domain.field().data_type() {
            return Ok(None);
        }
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
    read: Option<&calls::Read>,
    block: u32,
    decoding: &Decoding<'_>,
    mut charge: Charge,
) -> Result<DeclaredBodyProjection> {
    let target = decoding.fields.fields();
    let predicate = decoding.scan.and_then(|scan| scan.predicate.as_ref());
    let filtered = predicate.map(|filter| filter.schema.fields());
    let (output, condition) = if read.is_some() {
        let wire = calls::Source::wire(filtered.unwrap_or(target));
        (wire, filtered.map(|_| envelope_fields(target, read)))
    } else {
        (envelope_fields(target, read), filtered.map(|fields| envelope_fields(fields, read)))
    };
    let view = decoding.view.expect("a body read pins a publication");
    let envelope = declared.envelope();
    let mut trees: Vec<&Tree> = if read.is_some() { vec![&Tree::OuterCall] } else { Vec::new() };
    DeclaredBody::needed(&envelope.root, &output, &mut trees);
    if let Some(fields) = &condition {
        DeclaredBody::needed(&envelope.root, fields, &mut trees);
    }
    let operation = if read.is_some() { "calls" } else { "declarations" };
    let mut outer_charge = charge.split(0);
    let (_, loaded) = crate::storage::outers(
        view,
        code::state(block).0,
        &trees,
        &envelope.definitions,
        operation,
        &mut outer_charge,
    )?;
    let calls = if let Some(read) = read {
        let [Some(call), event] = &loaded else {
            unreachable!("outers loaded OuterCall");
        };
        let source = calls::Source::open(
            read,
            decoding.scan.and_then(|scan| scan.name.as_ref()),
            (call, event.as_ref()),
            block,
            &(target, decoding.paths),
            predicate,
            &mut charge,
        )?;
        charge.absorb(outer_charge);
        Some(Box::new(source))
    } else {
        None
    };
    let outer = loaded.each_ref().map(Option::as_ref);
    let body = compile_envelope(envelope, outer, output, decoding, &mut charge)?;
    let condition = match condition {
        Some(fields) => compile_envelope(envelope, outer, fields, decoding, &mut charge)?,
        None => None,
    };
    Ok(DeclaredBodyProjection { body, condition, calls, charge })
}

fn envelope_fields(
    fields: &arrow::datatypes::Fields,
    calls: Option<&calls::Read>,
) -> arrow::datatypes::Fields {
    if calls.is_none()
        && let Some((_, field)) = fields.find("value")
        && let DataType::Struct(members) = field.data_type()
    {
        return members.clone();
    }
    fields
        .iter()
        .filter(|field| matches!(field.name().as_str(), "address" | "extensions"))
        .cloned()
        .collect()
}

fn compile_envelope(
    envelope: &shukuzo_core::schema::declaration::Wire<shukuzo_core::extrinsic::Envelope<Tree>>,
    outer: [Option<&Stored>; 2],
    selected: arrow::datatypes::Fields,
    decoding: &Decoding<'_>,
    charge: &mut Charge,
) -> Result<Option<DeclaredBody>> {
    if selected.is_empty() {
        return Ok(None);
    }
    DeclaredBody::compile(envelope, outer, selected, decoding.ss58, charge)
        .map(Some)
        .map_err(body_error)
}

fn body_error(failure: shukuzo_core::schema::alignment::AlignmentError) -> DataFusionError {
    if matches!(failure, shukuzo_core::schema::alignment::AlignmentError::MissingSs58Format) {
        error::external("extrinsics")(failure)
    } else {
        error::external("history projection")(failure)
    }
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
    fn decode_versions(
        &self,
        rows: &[Version<'_>],
        entry: &Entry,
        condition: Option<&Self>,
        decoding: &mut Decoding<'_>,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let prefix = entry_prefix(entry);
        if rows.iter().any(|row| !row.key.starts_with(prefix)) {
            return Err(error::external("history")(StoreError::UnexpectedKey));
        }
        let step = self
            .limit
            .min(decoding.batch_size.get())
            .min(condition.map(|filter| filter.limit).unwrap_or(usize::MAX));
        let mut admit = decoding.decoded.split(0);
        let mut matched = Vec::new();
        let mut filter_charge = admit.split(0);
        let rows = self.matching(rows, &mut matched, &mut filter_charge)?;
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
            let mut scratch = admit.split(0);
            let mut filtered = Vec::new();
            let slice = if let Some(condition) = condition {
                let predicate = decoding
                    .scan
                    .and_then(|scan| scan.predicate.as_ref())
                    .expect("a condition has a predicate");
                let batch = condition.decode_chunk(
                    slice,
                    prefix,
                    decoding.errors.as_deref_mut(),
                    decoding.point_block,
                    decoding.view,
                    &mut scratch,
                )?;
                scratch.reserve(&mut filtered, slice.len()).map_err(error::external("history"))?;
                filtered.extend_from_slice(slice);
                predicate.retain(&batch, &mut filtered, &mut scratch)?;
                filtered.as_slice()
            } else {
                slice
            };
            at = end;
            if !slice.is_empty() {
                let batch = self.decode_chunk(
                    slice,
                    prefix,
                    decoding.errors.as_deref_mut(),
                    decoding.point_block,
                    decoding.view,
                    &mut admit,
                )?;
                output.push(batch);
            }
        }
        Ok(())
    }

    fn matching<'rows, 'data>(
        &self,
        rows: &'rows [Version<'data>],
        matched: &'rows mut Vec<Version<'data>>,
        filter_charge: &mut Charge,
    ) -> Result<&'rows [Version<'data>]> {
        // The runtime's encoder is the only writer and gives one encoding per value of a type;
        // `value_equals` is built under the declared type the rows decode with, or absent.
        Ok(match self.value_equals.as_deref() {
            Some(expected) => {
                let count = rows
                    .iter()
                    .filter(|row| row.value.is_some_and(|value| value.bytes == expected))
                    .count();
                if count == 0 {
                    return Ok(&[]);
                }
                filter_charge
                    .reserve(matched, count)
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
        })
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
        let mut value = self
            .value
            .as_ref()
            .map(|program| program.decoder(slice.len(), &mut window))
            .transpose()
            .map_err(error::external("history"))?;
        let mut suffixes = Vec::with_capacity(slice.len());
        let mut blocks = Vec::with_capacity(slice.len());
        for row in slice {
            Self::decode_row(row, &mut value, errors.as_deref_mut(), point_block, &mut window)?;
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

    fn decode_row<'input>(
        row: &Version<'input>,
        value: &mut Option<shukuzo_core::decode::program::Decoder<'_, 'input>>,
        errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        window: &mut Charge,
    ) -> Result<()> {
        let Some(mut decoder) = value.take() else { return Ok(()) };
        let Some(StorageBytes { hashed: _, bytes }) = row.value else {
            decoder.append_null(window).map_err(error::external("history"))?;
            *value = Some(decoder);
            return Ok(());
        };
        let error_block = point_block.unwrap_or(row.block);
        let resolver = errors.map(|errors| (error_block, errors.as_resolver()));
        let (next, rest) =
            decoder.append_with(bytes, resolver, window).map_err(error::external("history"))?;
        if !rest.is_empty() {
            return Err(error::external("history")(StoreError::UnexpectedBytes));
        }
        *value = Some(next);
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

#[derive(Clone, Copy)]
struct BodyRow<'input> {
    index: Option<u32>,
    block: u32,
    hashed: bool,
    bytes: Option<&'input [u8]>,
}

impl DeclaredBodyProjection {
    pub(crate) fn call_selection(&self) -> Option<&calls::Selected> {
        self.calls.as_deref().map(calls::Source::selection)
    }

    // One extrinsic can satisfy the entire call limit.
    fn input_limit(&self, decoding: &Decoding<'_>) -> usize {
        if self.calls.is_some() && decoding.scan.is_some_and(|scan| scan.fetch.is_some()) {
            1
        } else {
            schema::batch_rows(decoding.fields).min(decoding.batch_size.get())
        }
    }

    fn decode_versions(
        &mut self,
        versions: &[Version<'_>],
        decoding: &mut Decoding<'_>,
        remaining: &mut usize,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let mut parts = Vec::new();
        let mut held = decoding.decoded.split(0);
        let step = self.input_limit(decoding);
        let skip_empty = decoding.scan.is_some_and(|scan| scan.exclude_empty);
        let reverse = decoding.scan.is_some_and(|scan| scan.reverse == Direction::Reverse);
        for version in versions {
            let start = parts.len();
            let extrinsics = version.extrinsics().map_err(error::external("history"))?;
            // Bound: each step consumes one entry of the block's body.
            for next in extrinsics {
                let next = next.map_err(error::external("history"))?;
                if next.ordinal.is_none() && skip_empty {
                    continue;
                }
                if parts.len() == parts.capacity() {
                    let additional = parts.len().max(1);
                    held.reserve(&mut parts, additional).map_err(error::external("history"))?;
                }
                parts.push(BodyRow {
                    index: next.ordinal,
                    block: version.block,
                    hashed: next.hashed,
                    bytes: next.ordinal.map(|_| next.encoded),
                });
                if reverse || parts.len() < step.min(*remaining) {
                    continue;
                }
                self.emit_parts(&parts, step, decoding, remaining, output)?;
                parts.clear();
                if *remaining == 0 {
                    return Ok(());
                }
            }
            if !reverse {
                continue;
            }
            parts.get_mut(start..).expect("the appended body is the suffix").reverse();
            if parts.len() >= step.min(*remaining) {
                self.emit_parts(&parts, step, decoding, remaining, output)?;
                parts.clear();
                if *remaining == 0 {
                    return Ok(());
                }
            }
        }
        self.emit_parts(&parts, step, decoding, remaining, output)
    }

    fn decode_batch(
        &mut self,
        batch: &RecordBatch,
        decoding: &mut Decoding<'_>,
        remaining: &mut usize,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let step = self.input_limit(decoding);
        let indices = batch.column(0).as_primitive::<UInt32Type>();
        let blocks = batch.column(1).as_primitive::<UInt32Type>();
        let hashed = batch.column(2).as_boolean();
        let raw_values = batch.column(3).as_binary::<i32>();
        let mut parts = Vec::new();
        let mut held = decoding.decoded.split(0);
        held.reserve(&mut parts, batch.num_rows()).map_err(error::external("history"))?;
        let hash = decoding.scan.and_then(|scan| scan.hash.as_ref());
        for row in 0..batch.num_rows() {
            let bytes = raw_values.value(row);
            if hash.is_some_and(|hash| sp_core::hashing::blake2_256(bytes) != hash.0) {
                continue;
            }
            parts.push(BodyRow {
                index: Some(indices.value(row)),
                block: blocks.value(row),
                hashed: hashed.value(row),
                bytes: Some(bytes),
            });
        }
        self.emit_parts(&parts, step, decoding, remaining, output)
    }

    fn emit_parts(
        &mut self,
        parts: &[BodyRow<'_>],
        step: usize,
        decoding: &mut Decoding<'_>,
        remaining: &mut usize,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let mut at = 0;
        // Bound: each pass consumes at least one body row or exhausts the fetch.
        while at < parts.len() && *remaining > 0 {
            let end = chunk_end(parts, at, step.min(*remaining), |row| {
                row.bytes.map(<[u8]>::len).unwrap_or(0)
            });
            let slice = parts.get(at..end).expect("chunk bounds lie within body rows");
            let mut window = decoding.decoded.split(0);
            let mut selected = Vec::new();
            let mut scratch = window.split(0);
            let slice = if self.calls.is_none()
                && let Some(predicate) = decoding.scan.and_then(|scan| scan.predicate.as_ref())
            {
                let batch = Self::batch(
                    slice,
                    decoding,
                    &predicate.schema,
                    self.condition.as_ref(),
                    None,
                    *remaining,
                    &mut scratch,
                )?;
                scratch.reserve(&mut selected, slice.len()).map_err(error::external("history"))?;
                selected.extend_from_slice(slice);
                predicate.retain(&batch, &mut selected, &mut scratch)?;
                selected.as_slice()
            } else {
                slice
            };
            at = end;
            if !slice.is_empty() {
                let batch = Self::batch(
                    slice,
                    decoding,
                    decoding.fields,
                    self.body.as_ref(),
                    self.calls.as_deref_mut().map(|calls| (calls, self.condition.as_ref())),
                    *remaining,
                    &mut window,
                )?;
                *remaining -= batch.num_rows();
                let batch =
                    schema::output::owned(batch, window).map_err(error::external("history"))?;
                push_sliced(&batch, decoding.batch_size, output);
            }
        }
        Ok(())
    }

    fn envelope(
        body: &DeclaredBody,
        slice: &[BodyRow<'_>],
        blocks: &[u32],
        decoding: &mut Decoding<'_>,
        window: &mut Charge,
    ) -> Result<ArrayRef> {
        let encoded: Vec<_> = slice.iter().map(|row| row.bytes).collect();
        let errors = decoding.errors.as_deref_mut().map(|errors| (blocks, errors.as_resolver()));
        body.decode_with(&encoded, errors, window)
            .map_err(StoreError::from)
            .map_err(error::external("history"))
    }

    fn physical(
        name: &str,
        datatype: &DataType,
        slice: &[BodyRow<'_>],
        hash: Option<&sp_core::H256>,
        window: &mut Charge,
    ) -> Result<ArrayRef> {
        let count = slice.len();
        Ok(match name {
            "hash" => {
                let mut builder =
                    FixedSizeBinaryBuilder::with_capacity(count, crate::block::HASH_WIDTH);
                for row in slice {
                    let bytes = row.bytes.expect("a selected extrinsic has bytes");
                    let digest = match hash {
                        Some(hash) => hash.0,
                        None => sp_core::hashing::blake2_256(bytes),
                    };
                    builder.append_value(digest)?;
                }
                Arc::new(builder.finish())
            }
            "size" => Arc::new(UInt32Array::from_iter_values(slice.iter().map(|row| {
                u32::try_from(row.bytes.expect("a selected extrinsic has bytes").len())
                    .expect("an encoded extrinsic fits its block")
            }))),
            "value" if datatype == &DataType::Null => Arc::new(arrow::array::NullArray::new(count)),
            "value" | "encoded" => {
                let bytes =
                    slice.iter().map(|row| row.bytes.map(<[u8]>::len).unwrap_or(0)).sum::<usize>();
                window
                    .grow(bytes + count * size_of::<u128>())
                    .map_err(error::external("history"))?;
                Arc::new(BinaryViewArray::from_iter(slice.iter().map(|row| row.bytes)))
            }
            other => {
                return Err(DataFusionError::Internal(format!(
                    "unexpected extrinsic column {other}"
                )));
            }
        })
    }

    fn batch(
        slice: &[BodyRow<'_>],
        decoding: &mut Decoding<'_>,
        fields: &SchemaRef,
        body: Option<&DeclaredBody>,
        calls: Option<(&mut calls::Source, Option<&DeclaredBody>)>,
        remaining: usize,
        window: &mut Charge,
    ) -> Result<RecordBatch> {
        let blocks: Vec<_> = if fields.fields().find("timestamp").is_some()
            || calls.is_some()
            || decoding.errors.is_some()
        {
            slice.iter().map(|row| row.block).collect()
        } else {
            Vec::new()
        };
        let mut value =
            body.map(|body| Self::envelope(body, slice, &blocks, decoding, window)).transpose()?;
        let expanded = if let Some((calls, address)) = calls {
            let decoded = value.as_ref().expect("a call has an envelope");
            let expanded = calls.expand(
                &blocks,
                decoded,
                fields.fields(),
                (remaining, decoding.scan.map(|scan| scan.reverse).unwrap_or(Direction::Forward)),
                window,
                |predicate, expanded, scratch| {
                    Self::columns(
                        slice,
                        &blocks,
                        decoding,
                        &predicate.schema,
                        Some(decoded),
                        Some(expanded),
                        scratch,
                    )
                },
            )?;
            if expanded.is_empty() {
                return Ok(RecordBatch::new_empty(Arc::clone(fields)));
            }
            if let Some(address) = address {
                let parents = expanded.parents();
                window
                    .grow(parents.len() * (size_of::<BodyRow<'_>>() + size_of::<u32>()))
                    .map_err(error::external("calls"))?;
                let selected: Vec<_> = parents
                    .iter()
                    .map(|&parent| {
                        *slice
                            .get(usize::try_from(parent).expect("a parent index fits usize"))
                            .expect("each parent belongs to the batch")
                    })
                    .collect();
                let selected_blocks: Vec<_> = selected.iter().map(|row| row.block).collect();
                value =
                    Some(Self::envelope(address, &selected, &selected_blocks, decoding, window)?);
            }
            Some(expanded)
        } else {
            None
        };
        Self::columns(slice, &blocks, decoding, fields, value.as_ref(), expanded, window)
    }

    fn columns(
        slice: &[BodyRow<'_>],
        blocks: &[u32],
        decoding: &Decoding<'_>,
        fields: &SchemaRef,
        value: Option<&ArrayRef>,
        mut expanded: Option<calls::Expanded>,
        window: &mut Charge,
    ) -> Result<RecordBatch> {
        let hash = decoding.scan.and_then(|scan| scan.hash.as_ref());
        let (count, parents) =
            expanded.as_mut().map(calls::Expanded::rows).unwrap_or((slice.len(), None));
        let rows = match &parents {
            Some(parents) => either::Either::Left(parents.values().iter().map(|&parent| {
                slice
                    .get(usize::try_from(parent).expect("a parent index fits usize"))
                    .expect("a call belongs to an extrinsic")
            })),
            None => either::Either::Right(slice.iter()),
        };
        let mut columns = Vec::with_capacity(fields.fields().len());
        for field in fields.fields() {
            let column: ArrayRef = match field.name().as_str() {
                "index" | "extrinsic" => {
                    Arc::new(UInt32Array::from_iter(rows.clone().map(|row| row.index)))
                }
                "block" => {
                    Arc::new(UInt32Array::from_iter_values(rows.clone().map(|row| row.block)))
                }
                "timestamp" => {
                    let time = timestamp_column(decoding.view, blocks, window)?;
                    match &parents {
                        Some(parents) => arrow::compute::take(&time, parents, None)?,
                        None => time,
                    }
                }
                "hashed" => Arc::new(BooleanArray::from_iter(rows.clone().map(|row| row.hashed))),
                name @ ("address" | "extensions") => {
                    let envelope = value.expect("the envelope projects this field").as_struct();
                    let member = envelope.column_by_name(name).expect("a selected envelope field");
                    match &parents {
                        Some(parents) if envelope.column_by_name("call").is_some() => {
                            arrow::compute::take(member, parents, None)?
                        }
                        _ => Arc::clone(member),
                    }
                }
                "call" | "pallet" | "name" | "encoded" | "value"
                    if let Some(calls) = &mut expanded =>
                {
                    calls.column(field, window)?
                }
                "value" if let Some(value) = value => Arc::clone(value),
                other => Self::physical(other, field.data_type(), slice, hash, window)?,
            };
            let column = if column.data_type() == field.data_type() {
                column
            } else {
                let bytes =
                    schema::view_bytes(column.as_ref()).map_err(error::external("history"))?;
                window.grow(bytes).map_err(error::external("history"))?;
                arrow::compute::cast(&column, field.data_type())?
            };
            columns.push(column);
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(fields),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(count)),
        )?)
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
    Ok(delivery(batches, decoding.fields))
}

fn decode(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mut remaining = decoding.scan.and_then(|scan| scan.fetch).unwrap_or(usize::MAX);
    if matches!(entry, Entry::Extrinsics) {
        if decoding.fields.fields().is_empty()
            && decoding.scan.is_none_or(|scan| scan.predicate.is_none())
            && !typed.is_some_and(|typed| {
                matches!(typed.declared, Declared::Bodies { source: _, calls: Some(_) })
            })
        {
            return imported(rows, entry, decoding, output);
        }
        if typed.is_none() {
            return DeclaredBodyProjection::default().decode_versions(
                rows,
                decoding,
                &mut remaining,
                output,
            );
        }
    }
    let Some(typed) = typed else { return imported(rows, entry, decoding, output) };
    if decoding.fields.fields().is_empty()
        && decoding.scan.is_none_or(|scan| scan.predicate.is_none())
        && matches!(typed.declared, Declared::Storage(_))
    {
        return push_counted(rows.len(), decoding, output);
    }
    let mut rest = rows;
    // Bound: each pass consumes the next nonempty run of versions.
    while let Some(first) = rest.first()
        && remaining > 0
    {
        let mut recipe = decoding.recipe(typed, first.block)?;
        let count = match recipe.as_ref() {
            Recipe::Body { blocks, projection: _ }
            | Recipe::Storage { blocks, declaration: _, removed: _, projection: _, condition: _ } => {
                rest.iter()
                    .take_while(|row| blocks.contains(&decoding.point_block.unwrap_or(row.block)))
                    .count()
            }
        };
        let (group, after) =
            rest.split_at_checked(count).expect("the run lies within the versions");
        match recipe.as_mut() {
            Recipe::Storage { blocks: _, declaration: _, removed: _, projection, condition } => {
                projection.decode_versions(group, entry, condition.as_deref(), decoding, output)?
            }
            Recipe::Body { blocks: _, projection } => {
                projection.decode_versions(group, decoding, &mut remaining, output)?
            }
        }
        *decoding.active = Some(recipe);
        rest = after;
    }
    Ok(())
}

/// Decodes the runs of bodies the postings named.
pub(crate) fn bodies(
    batch: &RecordBatch,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
) -> Result<Batches> {
    let mut batches = Vec::new();
    let mut remaining = decoding.scan.and_then(|scan| scan.fetch).unwrap_or(usize::MAX);
    if let Some(typed) = typed {
        let numbers = batch
            .column_by_name("block")
            .expect("a body batch holds its blocks")
            .as_primitive::<UInt32Type>();
        let mut offset = 0;
        // Bound: each pass consumes one nonempty run from the batch.
        while let Some(&first) = numbers.values().get(offset)
            && remaining > 0
        {
            let mut recipe = decoding.recipe(typed, first)?;
            let Recipe::Body { blocks, projection } = recipe.as_mut() else {
                unreachable!("body postings index bodies")
            };
            let length = numbers
                .values()
                .iter()
                .skip(offset)
                .take_while(|block| blocks.contains(*block))
                .count();
            projection.decode_batch(
                &batch.slice(offset, length),
                decoding,
                &mut remaining,
                &mut batches,
            )?;
            *decoding.active = Some(recipe);
            offset += length;
        }
    } else {
        DeclaredBodyProjection::default().decode_batch(
            batch,
            decoding,
            &mut remaining,
            &mut batches,
        )?;
    }
    Ok(delivery(batches, decoding.fields))
}

/// Even when all candidates were rejected, return control to the stream between deliveries.
fn delivery(mut batches: Vec<RecordBatch>, fields: &SchemaRef) -> Batches {
    if batches.is_empty() {
        batches.push(RecordBatch::new_empty(Arc::clone(fields)));
    }
    Box::new(batches.into_iter().map(Ok))
}

fn imported(
    rows: &[Version<'_>],
    entry: &Entry,
    decoding: &mut Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mode = if decoding.scan.is_some_and(|scan| scan.exclude_empty) {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    let predicate = decoding.scan.and_then(|scan| scan.predicate.as_ref());
    if decoding.fields.fields().is_empty() && predicate.is_none() {
        let count =
            shukuzo_store::import::count(entry, rows, mode).map_err(error::external("history"))?;
        return push_counted(count, decoding, output);
    }
    let prefix = entry_prefix(entry);
    if rows.iter().any(|row| !row.key.starts_with(prefix)) {
        return Err(error::external("history")(StoreError::UnexpectedKey));
    }
    let mut scratch = decoding.decoded.split(0);
    let mut selected = Vec::new();
    let rows = if let Some(predicate) = predicate {
        let batch = raw_batch(rows, prefix, &predicate.schema, decoding.view, &mut scratch)?;
        scratch.reserve(&mut selected, rows.len()).map_err(error::external("history"))?;
        selected.extend_from_slice(rows);
        predicate.retain(&batch, &mut selected, &mut scratch)?;
        selected.as_slice()
    } else {
        rows
    };
    if rows.is_empty() {
        return Ok(());
    }
    let mut window = decoding.decoded.split(0);
    let batch = raw_batch(rows, prefix, decoding.fields, decoding.view, &mut window)?;
    let batch = schema::output::owned(batch, window).map_err(error::external("history"))?;
    push_sliced(&batch, decoding.batch_size, output);
    Ok(())
}

fn raw_batch(
    rows: &[Version<'_>],
    prefix: &[u8],
    fields: &SchemaRef,
    view: Option<&ReadView>,
    charge: &mut Charge,
) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(fields.fields().len());
    for field in fields.fields() {
        charge.grow(rows.len() * size_of::<u128>()).map_err(error::external("history"))?;
        let column: ArrayRef = match field.name().as_str() {
            "block" => Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.block))),
            "timestamp" => {
                if let Some(view) = view {
                    let blocks: Vec<_> = rows.iter().map(|row| row.block).collect();
                    timestamp_column(Some(view), &blocks, charge)?
                } else {
                    arrow::array::new_null_array(field.data_type(), rows.len())
                }
            }
            "hashed" => Arc::new(BooleanArray::from_iter(
                rows.iter().map(|row| row.value.map(|value| value.hashed)),
            )),
            name @ ("key" | "suffix" | "value") => {
                let values = rows.iter().map(|row| match name {
                    "key" => Some(row.key),
                    "suffix" => row.key.get(prefix.len()..),
                    _ => row.value.map(|value| value.bytes),
                });
                charge
                    .grow(values.clone().flatten().map(<[u8]>::len).sum())
                    .map_err(error::external("history"))?;
                if field.data_type() == &DataType::Binary {
                    Arc::new(arrow::array::BinaryArray::from_iter(values))
                } else {
                    Arc::new(BinaryViewArray::from_iter(values))
                }
            }
            name => return Err(DataFusionError::Internal(format!("unexpected raw field {name}"))),
        };
        columns.push(column);
    }
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(fields),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows.len())),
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

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn programs(
        projection: &DeclaredBodyProjection,
    ) -> impl Iterator<Item = &DeclaredBody> {
        projection.condition.iter().chain(&projection.body)
    }

    pub(crate) const fn body(projection: &DeclaredBodyProjection) -> Option<&DeclaredBody> {
        projection.body.as_ref()
    }
}
