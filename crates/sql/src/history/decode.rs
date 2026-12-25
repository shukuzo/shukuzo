use core::num::NonZeroUsize;
use std::borrow::Cow;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray as _, BooleanArray, FixedSizeBinaryBuilder, RecordBatch,
    RecordBatchOptions, UInt32Array,
};
use arrow::datatypes::{DataType, SchemaRef, UInt32Type};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_expr::PhysicalExpr;
use frame_decode::storage::StorageHasher;
use shukuzo_core::decode::program::declared::{Binding, Selection};
use shukuzo_core::decode::program::walk::Stored;
use shukuzo_core::decode::program::{Program, bytes};
use shukuzo_core::extrinsic::table::DeclaredBody;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::storage::KeyBatch;
use shukuzo_store::file::Version;
use shukuzo_store::import::Direction;
use shukuzo_store::{StoreError, code, schema};

use crate::boundary::Client;
use crate::history::{Declared, Typed};
use crate::{calls, error, predicate, table};

pub(crate) type Batches = Box<dyn Iterator<Item = Result<RecordBatch>> + Send>;

/// A filter, and the columns it reads, decoded before the rest of a row.
pub(crate) struct Condition {
    expression: Arc<dyn PhysicalExpr>,
    columns: DeclaredStorage,
}

const _: () = assert!(size_of::<Condition>() <= 512, "a recipe holds at most two conditions");

/// What the decoders of one input's rows share.
pub(crate) struct Decoding<'shape> {
    pub scan: &'shape crate::history::Scan,
    pub active: &'shape mut Option<Box<Recipe>>,
    /// The most rows in one batch.
    pub batch_size: NonZeroUsize,
    /// Block-bound resolver for selected `sp_runtime::ModuleError` values.
    pub errors: Option<&'shape mut crate::errors::Errors>,
    /// For point reads (`VERSION AS OF block`), the requested point block whose declaration types
    /// the rows; `None` for history reads where each row resolves at its own `row.block`.
    pub point_block: Option<u32>,
}

pub(crate) enum Recipe {
    Storage {
        blocks: core::ops::RangeInclusive<u32>,
        declaration: Arc<crate::storage::Declaration>,
        removed: bool,
        projection: DeclaredStorage,
        conditions: Vec<Condition>,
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
                Self::Storage { blocks, declaration, removed, projection: _, conditions: _ },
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
                    conditions: _,
                },
                Declared::Bodies { source: _, calls: _ },
            )
            | (Self::Body { blocks: _, projection: _ }, Declared::Storage(_)) => false,
        }
    }

    fn open(typed: &Typed, block: u32, decoding: &Decoding<'_>) -> Result<Self> {
        match &typed.declared {
            Declared::Storage(storage) => {
                let removed = typed.removed.is_some();
                let client = &decoding.scan.source.client;
                let at = if removed { storage.first } else { block };
                let span = crate::storage::selection(client, &storage.name, at)?;
                let blocks = if removed { 0..=u32::MAX } else { span };
                let predicate = decoding.scan.predicate.as_ref();
                let entry = &storage.wire;
                let mut trees: Vec<&Tree> = entry.root.keys.iter().collect();
                if !removed
                    && (decoding.scan.source.schema.fields().find("value").is_some()
                        || predicate
                            .is_some_and(|filter| filter.schema.fields().find("value").is_some()))
                {
                    trees.push(&entry.root.value);
                }
                let (_, loaded) = crate::storage::load_outers(
                    client,
                    code::state(at),
                    &trees,
                    &entry.definitions,
                    "declarations",
                )?;
                let outer = loaded.each_ref().map(Option::as_ref);
                let options = StorageOptions {
                    aligned: typed.aligned.as_deref(),
                    value_paths: decoding
                        .scan
                        .source
                        .selection
                        .as_ref()
                        .and_then(|(paths, _)| paths.as_deref()),
                    removed,
                    ss58: decoding.scan.source.ss58,
                    value_literal: decoding.scan.value_literal.as_deref(),
                };
                let mut conditions = Vec::new();
                if let Some(predicate) = predicate {
                    let filter = StorageOptions {
                        aligned: typed.aligned.as_deref(),
                        value_paths: predicate.paths.as_deref(),
                        removed,
                        ss58: decoding.scan.source.ss58,
                        value_literal: None,
                    };
                    conditions.push(Condition {
                        expression: Arc::clone(&predicate.expression),
                        columns: compile_storage(entry, outer, &predicate.schema, &filter)?,
                    });
                }
                let target = &decoding.scan.source.schema;
                let filter = decoding.scan.pruning.reading("value", target)?;
                if let Some((fields, expression)) = filter {
                    let columns = compile_storage(entry, outer, &fields, &options)?;
                    conditions.push(Condition { expression, columns });
                }
                let projection = compile_storage(entry, outer, target, &options)?;
                let declaration = Arc::clone(storage);
                Ok(Self::Storage { blocks, declaration, removed, projection, conditions })
            }
            Declared::Bodies { source, calls } => {
                let body = source.open(block)?;
                let blocks = body.blocks.clone();
                let projection = compile_body(&body, calls.as_ref(), block, decoding)?;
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
}

#[derive(Default)]
pub(crate) struct DeclaredBodyProjection {
    body: Option<DeclaredBody>,
    condition: Option<DeclaredBody>,
    calls: Option<Box<calls::Source>>,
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
            Program::declared(&binding, &selection, &mut Charge::default())
        } else {
            Program::skip_declared(&binding)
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
                    return Err(error::defect(&format!("unexpected storage column {name}")));
                }
            }
        }
    }
    let keys = compile_keys(entry, outer, target, options, &hashers, &key_mask)?;
    let value_field = value_field.filter(|_| !removed);
    let value = match value_field {
        Some(field) => Some(compile_value(entry, outer, field, options)?),
        None => None,
    };
    let value_equals = match value_literal {
        Some(literal) if !removed => {
            encode_value_literal(&entry.root.value, aligned, literal, ss58)?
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
    })
}

fn compile_value(
    entry: &shukuzo_core::schema::declaration::Wire<code::declared::Storage>,
    outer: [OuterRef<'_>; 2],
    field: &arrow::datatypes::FieldRef,
    options: &StorageOptions<'_>,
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
    Program::declared(&binding, &selection, &mut Charge::default())
        .map_err(error::external("history projection"))
}

fn encode_value_literal(
    tree: &Tree,
    aligned: Option<&crate::storage::Aligned>,
    literal: &dyn Array,
    ss58: Option<shukuzo_core::ss58::Format>,
) -> Result<Option<Vec<u8>>> {
    let Some(aligned_domain) = aligned.and_then(|aligned| aligned.domain("value")) else {
        return Ok(None);
    };
    let mut declaration = shukuzo_core::schema::alignment::Shape::bound_reserved("value", tree)
        .map_err(error::external("history projection"))?;
    if !aligned_domain.shape().same_encoding(&declaration) {
        // An added member changes the aligned key. Its SQL type changes only when an
        // option needs a tag to distinguish None from an absent member.
        let field = declaration.argument().map_err(error::external("history projection"))?;
        if field.data_type() != aligned_domain.field().data_type() {
            return Ok(None);
        }
    }
    match declaration.native_literal(literal, 0, ss58) {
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
) -> Result<DeclaredBodyProjection> {
    let target = decoding.scan.source.schema.fields();
    let predicate = decoding.scan.predicate.as_ref();
    let filtered = predicate.map(|filter| filter.schema.fields());
    let (output, condition) = if read.is_some() {
        let wire = calls::Source::wire(filtered.unwrap_or(target));
        (wire, filtered.map(|_| envelope_fields(target, read)))
    } else {
        (envelope_fields(target, read), filtered.map(|fields| envelope_fields(fields, read)))
    };
    let client = &decoding.scan.source.client;
    let envelope = declared.envelope();
    let mut trees: Vec<&Tree> = if read.is_some() { vec![&Tree::OuterCall] } else { Vec::new() };
    DeclaredBody::needed(&envelope.root, &output, &mut trees);
    if let Some(fields) = &condition {
        DeclaredBody::needed(&envelope.root, fields, &mut trees);
    }
    let operation = if read.is_some() { "calls" } else { "declarations" };
    let (_, loaded) = crate::storage::load_outers(
        client,
        code::state(block),
        &trees,
        &envelope.definitions,
        operation,
    )?;
    let calls = if let Some(read) = read {
        let [Some(call), event] = &loaded else {
            unreachable!("outers loaded OuterCall");
        };
        let source = calls::Source::open(
            read,
            decoding.scan.name.as_ref(),
            (call, event.as_ref()),
            block,
            &(
                target,
                decoding.scan.source.selection.as_ref().and_then(|(paths, _)| paths.as_deref()),
            ),
            predicate,
        )?;

        Some(Box::new(source))
    } else {
        None
    };
    let outer = loaded.each_ref().map(Option::as_ref);
    let body = compile_envelope(envelope, outer, output, decoding)?;
    let condition = match condition {
        Some(fields) => compile_envelope(envelope, outer, fields, decoding)?,
        None => None,
    };
    Ok(DeclaredBodyProjection { body, condition, calls })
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
) -> Result<Option<DeclaredBody>> {
    if selected.is_empty() {
        return Ok(None);
    }
    DeclaredBody::compile(envelope, outer, selected, decoding.scan.source.ss58)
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

fn timestamps(client: &Client, blocks: &[u32]) -> Result<ArrayRef> {
    crate::block::time::gather(client, blocks.len(), blocks.iter().copied().map(Some))
}

impl DeclaredStorage {
    fn decode_versions(
        &self,
        rows: &[Version<'_>],
        entry: &Entry,
        conditions: &[Condition],
        decoding: &mut Decoding<'_>,
        output: &mut Vec<RecordBatch>,
    ) -> Result<()> {
        let prefix = crate::history::entry_prefix(entry);
        let limits = conditions.iter().map(|condition| condition.columns.limit);
        let step = limits.fold(self.limit.min(decoding.batch_size.get()), usize::min);
        // The runtime's encoder is the only writer and gives one encoding per value of a type;
        // `value_equals` is built under the declared type the rows decode with, or absent.
        let matched: Vec<_>;
        let rows = match self.value_equals.as_deref() {
            Some(expected) => {
                matched = rows
                    .iter()
                    .copied()
                    .filter(|row| row.value.is_some_and(|value| value.bytes == expected))
                    .collect();
                matched.as_slice()
            }
            None => rows,
        };
        let client = &decoding.scan.source.client;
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
            let mut kept = Cow::Borrowed(slice);
            for Condition { expression, columns } in conditions {
                let batch = columns.decode_chunk(
                    &kept,
                    prefix,
                    decoding.errors.as_deref_mut(),
                    decoding.point_block,
                    client,
                )?;
                predicate::retain(expression, &batch, kept.to_mut())?;
            }
            at = end;
            if !kept.is_empty() {
                let batch = self.decode_chunk(
                    &kept,
                    prefix,
                    decoding.errors.as_deref_mut(),
                    decoding.point_block,
                    client,
                )?;
                output.push(batch);
            }
        }
        Ok(())
    }

    fn decode_chunk(
        &self,
        slice: &[Version<'_>],
        prefix: &[u8],
        mut errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
        client: &Client,
    ) -> Result<RecordBatch> {
        let decoded_value = match &self.value {
            Some(program) => {
                Some(Self::decode_values(program, slice, errors.as_deref_mut(), point_block)?)
            }
            None => None,
        };
        let blocks: Vec<_> = slice.iter().map(|row| row.block).collect();
        let keys = if self.key_mask.contains(&true) {
            let suffixes = slice.iter().map(|row| row.key.strip_prefix(prefix));
            let suffixes: Option<Vec<_>> = suffixes.collect();
            let suffixes = suffixes.ok_or(StoreError::UnexpectedKey);
            let suffixes = suffixes.map_err(error::external("history"))?;
            Some(self.decode_keys(&suffixes, &blocks, errors, point_block)?)
        } else {
            None
        };
        let columns =
            self.assemble_columns(keys.as_ref(), &blocks, decoded_value.as_ref(), client)?;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.fields),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(slice.len())),
        )?)
    }

    /// The values of `rows`, those of a run decoded together: a run holds a value in every row or
    /// in none, and resolves its errors at one block.
    fn decode_values(
        program: &Program,
        rows: &[Version<'_>],
        mut errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
    ) -> Result<ArrayRef> {
        let mut decoder = program.decoder(rows.len());
        let whole = point_block.is_some() || !program.uses_errors();
        let runs = rows.chunk_by(|row, next| {
            row.value.is_some() == next.value.is_some() && (whole || row.block == next.block)
        });
        let mut inputs = Vec::with_capacity(rows.len());
        for run in runs {
            inputs.clear();
            inputs.extend(run.iter().filter_map(|row| row.value).map(|value| value.bytes));
            let [first, ..] = run else { unreachable!("a run holds a row") };
            if first.value.is_none() {
                for _ in run {
                    decoder.append_null();
                }
                continue;
            }
            let block = point_block.unwrap_or(first.block);
            let resolver = errors.as_deref_mut().map(|errors| (block, errors.as_resolver()));
            decoder =
                decoder.extend_with(&mut inputs, resolver).map_err(error::external("history"))?;
            if inputs.iter().any(|rest| !rest.is_empty()) {
                return Err(error::external("history")(StoreError::UnexpectedBytes));
            }
        }
        decoder.finish().map_err(error::external("history"))
    }

    fn decode_keys(
        &self,
        suffixes: &[&[u8]],
        blocks: &[u32],
        errors: Option<&mut crate::errors::Errors>,
        point_block: Option<u32>,
    ) -> Result<KeyBatch> {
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
        )
        .map_err(error::external("history"))
    }

    fn assemble_columns(
        &self,
        keys: Option<&KeyBatch>,
        blocks: &[u32],
        decoded_value: Option<&ArrayRef>,
        client: &Client,
    ) -> Result<Vec<ArrayRef>> {
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for (position, &slot) in self.columns.iter().enumerate() {
            let col: ArrayRef = match slot {
                StorageColumn::Key(index) => {
                    let column = keys.and_then(|keys| keys.column(index));
                    Arc::clone(column.expect("a selected key has a column"))
                }
                StorageColumn::Block => Arc::new(UInt32Array::from(Vec::from(blocks))),
                StorageColumn::Timestamp => timestamps(client, blocks)?,
                StorageColumn::Value => match decoded_value {
                    Some(column) => Arc::clone(column),
                    None => arrow::array::new_null_array(
                        self.fields.field(position).data_type(),
                        blocks.len(),
                    ),
                },
            };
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
        if self.calls.is_some() && decoding.scan.fetch.is_some() {
            1
        } else {
            schema::batch_rows(&decoding.scan.source.schema).min(decoding.batch_size.get())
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
        let step = self.input_limit(decoding);
        let skip_empty = decoding.scan.exclude_empty;
        let reverse = decoding.scan.reverse == Direction::Reverse;
        for version in versions {
            let start = parts.len();
            let extrinsics = version.extrinsics().map_err(error::external("history"))?;
            // Bound: each step consumes one entry of the block's body.
            for next in extrinsics {
                let next = next.map_err(error::external("history"))?;
                if next.ordinal.is_none() && skip_empty {
                    continue;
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
        let mut parts = Vec::with_capacity(batch.num_rows());
        let hash = decoding.scan.hash.as_ref();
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
            let mut selected;
            let slice = if self.calls.is_none()
                && let Some(predicate) = decoding.scan.predicate.as_ref()
            {
                let batch = Self::batch(
                    slice,
                    decoding,
                    &predicate.schema,
                    self.condition.as_ref(),
                    None,
                    *remaining,
                )?;
                selected = Vec::from(slice);
                predicate::retain(&predicate.expression, &batch, &mut selected)?;
                selected.as_slice()
            } else {
                slice
            };
            at = end;
            if !slice.is_empty() {
                let batch = Self::batch(
                    slice,
                    decoding,
                    &decoding.scan.source.schema,
                    self.body.as_ref(),
                    self.calls.as_deref_mut().map(|calls| (calls, self.condition.as_ref())),
                    *remaining,
                )?;
                *remaining -= batch.num_rows();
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
    ) -> Result<ArrayRef> {
        let encoded: Vec<_> = slice.iter().map(|row| row.bytes).collect();
        let errors = decoding.errors.as_deref_mut().map(|errors| (blocks, errors.as_resolver()));
        body.decode_with(&encoded, errors)
            .map_err(StoreError::from)
            .map_err(error::external("history"))
    }

    fn physical(
        name: &str,
        datatype: &DataType,
        slice: &[BodyRow<'_>],
        hash: Option<&sp_core::H256>,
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
            "value" | "encoded" => bytes::binary(slice.iter().map(|row| row.bytes))
                .map_err(error::external("history"))?,
            other => {
                return Err(error::defect(&format!("unexpected extrinsic column {other}")));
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
            body.map(|body| Self::envelope(body, slice, &blocks, decoding)).transpose()?;
        let expanded = if let Some((calls, address)) = calls {
            let decoded = value.as_ref().expect("a call has an envelope");
            let expanded = calls.expand(
                &blocks,
                decoded,
                fields.fields(),
                (remaining, decoding.scan.reverse),
                |predicate, expanded| {
                    Self::columns(
                        slice,
                        &blocks,
                        decoding,
                        &predicate.schema,
                        Some(decoded),
                        Some(expanded),
                    )
                },
            )?;
            if expanded.is_empty() {
                return Ok(RecordBatch::new_empty(Arc::clone(fields)));
            }
            if let Some(address) = address {
                let parents = expanded.parents();
                let selected: Vec<_> = parents
                    .iter()
                    .map(|&parent| {
                        *slice
                            .get(usize::try_from(parent).expect("a parent index fits usize"))
                            .expect("each parent belongs to the batch")
                    })
                    .collect();
                let selected_blocks: Vec<_> = selected.iter().map(|row| row.block).collect();
                value = Some(Self::envelope(address, &selected, &selected_blocks, decoding)?);
            }
            Some(expanded)
        } else {
            None
        };
        Self::columns(slice, &blocks, decoding, fields, value.as_ref(), expanded)
    }

    fn columns(
        slice: &[BodyRow<'_>],
        blocks: &[u32],
        decoding: &Decoding<'_>,
        fields: &SchemaRef,
        value: Option<&ArrayRef>,
        mut expanded: Option<calls::Expanded>,
    ) -> Result<RecordBatch> {
        let hash = decoding.scan.hash.as_ref();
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
                    let time = timestamps(&decoding.scan.source.client, blocks)?;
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
                    calls.column(field)?
                }
                "value" if let Some(value) = value => Arc::clone(value),
                other => Self::physical(other, field.data_type(), slice, hash)?,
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

/// Decodes one delivery of `entry`'s versions into batches of at most the decoding's size.
pub(crate) fn versions(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
) -> Result<Batches> {
    let mut batches = Vec::new();
    decode(rows, entry, typed, decoding, &mut batches)?;
    Ok(delivery(batches, &decoding.scan.source.schema))
}

fn decode(
    rows: &[Version<'_>],
    entry: &Entry,
    typed: Option<&Typed>,
    decoding: &mut Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mut remaining = decoding.scan.fetch.unwrap_or(usize::MAX);
    if matches!(entry, Entry::Extrinsics) {
        if decoding.scan.source.schema.fields().is_empty()
            && decoding.scan.predicate.is_none()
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
    if decoding.scan.source.schema.fields().is_empty()
        && decoding.scan.predicate.is_none()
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
            | Recipe::Storage {
                blocks,
                declaration: _,
                removed: _,
                projection: _,
                conditions: _,
            } => rest
                .iter()
                .take_while(|row| blocks.contains(&decoding.point_block.unwrap_or(row.block)))
                .count(),
        };
        let (group, after) =
            rest.split_at_checked(count).expect("the run lies within the versions");
        match recipe.as_mut() {
            Recipe::Storage { blocks: _, declaration: _, removed: _, projection, conditions } => {
                projection.decode_versions(group, entry, conditions, decoding, output)?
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
    let mut remaining = decoding.scan.fetch.unwrap_or(usize::MAX);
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
    Ok(delivery(batches, &decoding.scan.source.schema))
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
    decoding: &Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    let mode = if decoding.scan.exclude_empty {
        shukuzo_store::import::Empty::Exclude
    } else {
        shukuzo_store::import::Empty::Include
    };
    let predicate = decoding.scan.predicate.as_ref();
    if decoding.scan.source.schema.fields().is_empty() && predicate.is_none() {
        let count =
            shukuzo_store::import::count(entry, rows, mode).map_err(error::external("history"))?;
        return push_counted(count, decoding, output);
    }
    let prefix = crate::history::entry_prefix(entry);
    if rows.iter().any(|row| !row.key.starts_with(prefix)) {
        return Err(error::external("history")(StoreError::UnexpectedKey));
    }
    let client = &decoding.scan.source.client;
    let mut selected;
    let rows = if let Some(predicate) = predicate {
        let batch = raw_batch(rows, prefix, &predicate.schema, client)?;
        selected = Vec::from(rows);
        predicate::retain(&predicate.expression, &batch, &mut selected)?;
        selected.as_slice()
    } else {
        rows
    };
    if rows.is_empty() {
        return Ok(());
    }
    let batch = raw_batch(rows, prefix, &decoding.scan.source.schema, client)?;
    push_sliced(&batch, decoding.batch_size, output);
    Ok(())
}

fn raw_batch(
    rows: &[Version<'_>],
    prefix: &[u8],
    fields: &SchemaRef,
    client: &Client,
) -> Result<RecordBatch> {
    let mut columns = Vec::with_capacity(fields.fields().len());
    for field in fields.fields() {
        let column: ArrayRef = match field.name().as_str() {
            "block" => Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.block))),
            "timestamp" => {
                let blocks = rows.iter().map(|row| Some(row.block));
                crate::block::time::gather(client, rows.len(), blocks)?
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
                bytes::binary(values).map_err(error::external("history"))?
            }
            name => return Err(error::defect(&format!("unexpected raw field {name}"))),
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
    let rows = batch.num_rows();
    for offset in (0..rows).step_by(batch_size.get()) {
        output.push(batch.slice(offset, (rows - offset).min(batch_size.get())));
    }
}

fn push_counted(
    count: usize,
    decoding: &Decoding<'_>,
    output: &mut Vec<RecordBatch>,
) -> Result<()> {
    for batch in counted(count, Arc::clone(&decoding.scan.source.schema), decoding.batch_size) {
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
