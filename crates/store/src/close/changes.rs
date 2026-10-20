use crate::code::history;
use crate::import::index;
use crate::schema::{Batches, ExtrinsicBatches, FileSchema, Selected, Storage};
use crate::{Store, StoreError};
use arrow::array::cast::AsArray as _;
use arrow::array::{Array as _, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::SchemaRef;
use parity_scale_codec::{Compact, Decode as _};
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, Key, StorageBytes};

use shukuzo_core::decode::program::Decoder;
use shukuzo_core::extrinsic::table::{Selection, Table};
use shukuzo_core::storage::KeyBatch;
use sp_core::traits::CallContext;

use core::ops::RangeInclusive;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

// Raw storage and extrinsics batches share the block, hash and payload positions.
const RAW_KEY: usize = 0;
const EXTRINSIC_INDEX: usize = 0;
const RAW_BLOCK: usize = 1;
const RAW_HASHED: usize = 2;
const RAW_VALUE: usize = 3;
const EXTRINSIC_COLUMNS: usize = 4;

pub(crate) type Schemas = BTreeMap<Entry, Vec<(RangeInclusive<u32>, Option<FileSchema>)>>;
pub(crate) type Indices = BTreeMap<Entry, Vec<(RangeInclusive<u32>, Option<index::Sources>)>>;
/// One typed element: the position of its key, its block, its element index and its hashed flag.
struct Row {
    key: usize,
    block: u32,
    index: Option<u32>,
    hashed: Option<bool>,
}

pub(crate) fn storage_batch(
    batch: RecordBatch,
    storage: &Arc<Storage>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    charge: Charge,
) -> Result<Batches, StoreError> {
    typed(Input::Batch(batch), storage, columns, value, None, charge)
}

pub(crate) fn storage_rows(
    rows: Vec<crate::file::Row>,
    entry: &Entry,
    storage: &Arc<Storage>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    limit: Option<core::num::NonZeroUsize>,
    charge: Charge,
) -> Result<Batches, StoreError> {
    let prefix = match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
    };
    if rows.iter().any(|row| !row.key().starts_with(prefix)) {
        return Err(StoreError::UnexpectedKey);
    }
    typed(Input::Native { rows, prefix: prefix.len() }, storage, columns, value, limit, charge)
}

fn typed(
    input: Input,
    storage: &Arc<Storage>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    limit: Option<core::num::NonZeroUsize>,
    mut charge: Charge,
) -> Result<Batches, StoreError> {
    charge.grow(input.len() * size_of::<Unit>())?;
    let mut units = Vec::with_capacity(input.len());
    for row in 0..input.len() {
        units.push(input.unit(row, storage)?);
    }
    let fields = storage.selected_fields(columns.as_deref(), value.as_deref())?;
    let fields = match input {
        Input::Batch(_) => fields,
        Input::Native { rows: _, prefix: _ } => {
            Arc::new(arrow::datatypes::Schema::new_with_metadata(
                fields
                    .fields()
                    .iter()
                    .map(|field| shukuzo_core::schema::view(field))
                    .collect::<Vec<_>>(),
                fields.metadata().clone(),
            ))
        }
    };
    let value_at = storage.fields().index_of("value")?;
    let value_paths = if columns.as_ref().is_some_and(|columns| !columns.contains(&value_at)) {
        // reason: an unselected value is validated and passed over by type.
        Some(Arc::new(Selected::storage(storage, &[])?))
    } else {
        value
    };
    let limit = match limit {
        Some(limit) => limit.get().min(crate::schema::batch_rows(&fields)),
        None => crate::schema::batch_rows(&fields),
    };
    Ok(Batches::new(
        Typed {
            storage: Arc::clone(storage),
            fields,
            limit,
            input,
            units,
            columns,
            value_paths,
            at: Position { unit: 0, typed: 0, consumed: 0 },
        },
        charge,
    ))
}

pub(crate) fn extrinsics_batch(
    batch: RecordBatch,
    table: &Arc<Table>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    charge: Charge,
) -> Result<ExtrinsicBatches, StoreError> {
    let table = Arc::clone(table);
    let fields =
        crate::schema::extrinsics_selected_fields(&table, columns.as_deref(), value.as_deref())?;
    let value = if columns.as_ref().is_some_and(|columns| !columns.contains(&RAW_VALUE)) {
        Some(Arc::new(Selected::extrinsics(&table, &[])?))
    } else {
        value
    };
    let limit = crate::schema::batch_rows(&fields);
    let count = batch.num_rows();
    Ok(ExtrinsicBatches::new(
        Windows { batch, table, fields, columns, value, count, limit, start: 0 },
        charge,
    ))
}

/// The extrinsics of one batch, cut into windows of at most `limit` rows.
pub(crate) struct Windows {
    batch: RecordBatch,
    table: Arc<Table>,
    fields: SchemaRef,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    count: usize,
    limit: usize,
    /// The first row of the next window.
    start: usize,
}

impl Windows {
    /// The typed rows of the next window, or `None` past the last row.
    pub(crate) fn window(
        &mut self,
        charge: &mut Charge,
    ) -> Option<Result<RecordBatch, StoreError>> {
        let (count, limit, start) = (self.count, self.limit, self.start);
        if start >= count {
            return None;
        }
        self.start = start.saturating_add(limit);
        Some(self.batch(start, charge))
    }

    /// The typed rows of the window starting at row `start`.
    fn batch(&self, start: usize, charge: &mut Charge) -> Result<RecordBatch, StoreError> {
        let (count, limit) = (self.count, self.limit);
        extrinsics(
            &self.batch,
            start..(start + limit).min(count),
            &self.table,
            &self.fields,
            self.columns.as_deref(),
            self.value.as_deref().map(Selected::selection),
            charge,
        )
    }
}

/// The typed extrinsics of `rows` of `batch`.
fn extrinsics(
    batch: &RecordBatch,
    rows: core::ops::Range<usize>,
    table: &Table,
    fields: &SchemaRef,
    columns: Option<&[usize]>,
    selection: Option<&Selection>,
    charge: &mut Charge,
) -> Result<RecordBatch, StoreError> {
    charge.grow(rows.len() * size_of::<Body<'_>>())?;
    let parts: Vec<_> = rows.map(|row| body_of(batch, row)).collect();
    extrinsic_parts(&parts, table, fields, columns, selection, charge)
}

/// The extrinsic at `row` of `batch`.
fn body_of(batch: &RecordBatch, row: usize) -> Body<'_> {
    let index = batch.column(EXTRINSIC_INDEX).as_primitive::<arrow::datatypes::UInt32Type>();
    let hash = batch.column(RAW_HASHED).as_boolean();
    let body = batch.column(RAW_VALUE).as_binary::<i32>();
    Body {
        index: if index.is_valid(row) { Some(index.value(row)) } else { None },
        block: batch.column(RAW_BLOCK).as_primitive::<arrow::datatypes::UInt32Type>().value(row),
        hashed: if hash.is_valid(row) { Some(hash.value(row)) } else { None },
        body: if index.is_valid(row) { Some(body.value(row)) } else { None },
    }
}

/// An extrinsic's index, block, hashed flag and encoded body.
struct Body<'batch> {
    index: Option<u32>,
    block: u32,
    hashed: Option<bool>,
    body: Option<&'batch [u8]>,
}

fn extrinsic_parts(
    parts: &[Body<'_>],
    table: &Table,
    fields: &SchemaRef,
    columns: Option<&[usize]>,
    selection: Option<&Selection>,
    charge: &mut Charge,
) -> Result<RecordBatch, StoreError> {
    charge.grow(parts.len() * 64 + 256)?;
    let encoded: Vec<_> = parts.iter().map(|part| part.body).collect();
    let value = match selection {
        Some(selection) => table.rows_selection(&encoded, selection, charge)?,
        None => table.rows(&encoded, charge)?,
    };
    let count = match columns {
        Some(columns) => columns.len(),
        None => EXTRINSIC_COLUMNS,
    };
    // reason: `fields` holds one field for each selected column, and `arrays` one array for each.
    let arrays: Result<Vec<ArrayRef>, StoreError> = (0..count)
        .map(|at| extrinsic_column(at, columns, parts, &value))
        .zip(fields.fields())
        .map(|(array, field)| viewed(&array, field, charge))
        .collect();
    let arrays = arrays?;
    Ok(RecordBatch::try_new_with_options(
        Arc::clone(fields),
        arrays,
        &arrow::array::RecordBatchOptions::new().with_row_count(Some(parts.len())),
    )?)
}

/// The array of selected column number `at`, built from `parts`.
fn extrinsic_column(
    at: usize,
    columns: Option<&[usize]>,
    parts: &[Body<'_>],
    value: &ArrayRef,
) -> ArrayRef {
    let index = match columns {
        // reason: `at` is below the number of selected columns.
        Some(columns) => *columns.get(at).expect("a column position is below the count"),
        None => at,
    };
    match index {
        EXTRINSIC_INDEX => Arc::new(UInt32Array::from_iter(parts.iter().map(|part| part.index))),
        RAW_BLOCK => Arc::new(UInt32Array::from_iter_values(parts.iter().map(|part| part.block))),
        RAW_HASHED => Arc::new(BooleanArray::from_iter(parts.iter().map(|part| part.hashed))),
        RAW_VALUE => Arc::clone(value),
        _ => unreachable!(
            "the projected column indices come from the schema the store declared for the batch"
        ),
    }
}

/// `array` cast to the type of `field`, its view charged to `admit` when the types differ.
fn viewed(
    array: &ArrayRef,
    field: &arrow::datatypes::FieldRef,
    charge: &mut Charge,
) -> Result<ArrayRef, StoreError> {
    if array.data_type() != field.data_type() {
        charge.grow(crate::schema::view_bytes(array.as_ref())?)?;
    }
    Ok(arrow::compute::cast(array, field.data_type())?)
}

fn count_decode() {
    cfg_select! {
        test => tests::DECODES.set(tests::DECODES.get() + 1),
        _ => {}
    }
}

/// A stored row's consecutive elements and their SCALE byte range in the source buffer.
/// Deletions and empty sequences each produce one row without a value.
#[derive(Clone, Copy)]
struct Unit {
    row: usize,
    hashed: Option<bool>,
    count: u32,
    bytes: (usize, usize),
}

const _: () = assert!(
    size_of::<Unit>() == 4 * size_of::<usize>(),
    "a unit is four words: the row, the byte range, and the count with the hash flag packed in padding",
);

fn unit_of(
    row: usize,
    bytes: usize,
    value: Option<&StorageBytes<&[u8]>>,
    storage: &Storage,
) -> Result<Unit, StoreError> {
    let Some(&StorageBytes { hashed, bytes: encoded }) = value else {
        return Ok(Unit { row, hashed: None, count: 0, bytes: (0, 0) });
    };
    let mut input = encoded;
    let count =
        if storage.sequence().is_some() { Compact::<u32>::decode(&mut input)?.0 } else { 1 };
    Ok(Unit { row, hashed: Some(hashed), count, bytes: (bytes - input.len(), bytes) })
}

enum Input {
    Batch(RecordBatch),
    Native { rows: Vec<crate::file::Row>, prefix: usize },
}

impl Input {
    fn len(&self) -> usize {
        match self {
            Self::Batch(batch) => batch.num_rows(),
            Self::Native { rows, prefix: _ } => rows.len(),
        }
    }

    fn unit(&self, row: usize, storage: &Storage) -> Result<Unit, StoreError> {
        match self {
            Self::Batch(batch) => batch_unit(batch, row, storage),
            Self::Native { rows, prefix: _ } => native_unit(rows, row, storage),
        }
    }

    fn key(&self, row: usize) -> &[u8] {
        match self {
            Self::Batch(batch) => batch.column(RAW_KEY).as_binary::<i32>().value(row),
            Self::Native { rows, prefix } => native_row(rows, row)
                .key()
                .get(*prefix..)
                // reason: `storage_rows` checked that every key starts with the prefix.
                .expect("a native key holds its entry's prefix"),
        }
    }

    fn block(&self, row: usize) -> u32 {
        match self {
            Self::Batch(batch) => {
                batch.column(RAW_BLOCK).as_primitive::<arrow::datatypes::UInt32Type>().value(row)
            }
            Self::Native { rows, prefix: _ } => native_row(rows, row).block,
        }
    }

    fn bytes(&self, row: usize) -> &[u8] {
        match self {
            Self::Batch(batch) => batch.column(RAW_VALUE).as_binary::<i32>().value(row),
            Self::Native { rows, prefix: _ } => native_row(rows, row).payload(),
        }
    }
}

fn native_row(rows: &[crate::file::Row], row: usize) -> &crate::file::Row {
    // reason: every row asked for is below the input's length.
    rows.get(row).expect("a row is below the input's length")
}

/// The unit of row number `row` of a canonical raw `batch`.
fn batch_unit(batch: &RecordBatch, row: usize, storage: &Storage) -> Result<Unit, StoreError> {
    // reason: Storage::validate establishes the canonical input columns.
    let values = batch.column(RAW_VALUE).as_binary::<i32>();
    let value = if values.is_valid(row) {
        Some(StorageBytes {
            hashed: batch.column(RAW_HASHED).as_boolean().value(row),
            bytes: values.value(row),
        })
    } else {
        None
    };
    unit_of(row, values.value(row).len(), value.as_ref(), storage)
}

/// The unit of native row number `row` of `rows`.
fn native_unit(
    rows: &[crate::file::Row],
    row: usize,
    storage: &Storage,
) -> Result<Unit, StoreError> {
    let native = native_row(rows, row);
    let value = crate::file::storage(native.payload())?;
    unit_of(row, native.payload().len(), value.as_ref(), storage)
}

pub(crate) fn count_native_rows(
    rows: &[crate::file::Row],
    storage: &Storage,
) -> Result<usize, StoreError> {
    count(rows.len(), |row| native_unit(rows, row, storage))
}

/// The elements of `rows` units, each read by `unit`, an empty unit counting one.
fn count<U: FnMut(usize) -> Result<Unit, StoreError>>(
    rows: usize,
    mut unit: U,
) -> Result<usize, StoreError> {
    let mut count: usize = 0;
    for row in 0..rows {
        let elements = usize::try_from(unit(row)?.count.max(1));
        let next = elements.ok().and_then(|elements| count.checked_add(elements));
        let Some(next) = next else { return Err(StoreError::CountOverflow) };
        count = next;
    }
    Ok(count)
}

/// Typed rows of storage units, in their order, one bounded batch at a time.
pub(crate) struct Typed {
    storage: Arc<Storage>,
    fields: SchemaRef,
    limit: usize,
    input: Input,
    units: Vec<Unit>,
    columns: Option<Arc<[usize]>>,
    value_paths: Option<Arc<Selected>>,
    /// Where the next batch starts.
    at: Position,
}

/// A place in a list of units: a unit and how much of it is already typed.
#[derive(Clone, Copy)]
struct Position {
    /// The next unit.
    unit: usize,
    /// The elements of the next unit already typed.
    typed: u32,
    /// The bytes of the next unit already typed.
    consumed: usize,
}

/// The elements and the bytes of the next batch of `units`, which starts at `at`.
fn extent(units: &[Unit], limit: usize, at: &Position) -> (usize, usize) {
    let Position { unit: at_unit, typed, consumed } = *at;
    let mut capacity = 0_usize;
    let mut bytes = 0_usize;
    for (index, unit) in units.iter().skip(at_unit).enumerate() {
        if capacity == limit {
            break;
        }
        let remaining = unit.count.max(1).saturating_sub(if index == 0 { typed } else { 0 });
        // reason: `usize` holds 32 bits on every supported target.
        let count = usize::try_from(remaining).expect("an element count fits in usize");
        capacity = capacity.saturating_add(count).min(limit);
        bytes = bytes
            .saturating_add(unit.bytes.1 - unit.bytes.0 - if index == 0 { consumed } else { 0 });
    }
    (capacity, bytes)
}

/// The key suffixes of decoded rows, borrowed from the input.
type Suffixes<'input> = Vec<&'input [u8]>;

/// Decodes the next elements of `units` from `at` into `value`, up to `limit` rows, and moves `at`
/// past them.
fn fill<'program, 'input>(
    units: &[Unit],
    input: &'input Input,
    storage: &Storage,
    capacity: usize,
    at: &mut Position,
    mut value: Decoder<'program, 'input>,
    charge: &mut Charge,
) -> Result<(Decoder<'program, 'input>, Suffixes<'input>, Vec<Row>), StoreError> {
    let Position { unit: mut at_unit, mut typed, mut consumed } = *at;
    let mut suffixes = Vec::with_capacity(capacity);
    let mut rows: Vec<Row> = Vec::with_capacity(capacity);
    while rows.len() < capacity {
        let Some(&unit) = units.get(at_unit) else { break };
        let mut element = typed;
        let mut offset = unit.bytes.0 + consumed;
        let block = input.block(unit.row);
        let hashed = unit.hashed;
        if element == 0 {
            count_decode();
        }
        let key = suffixes.len();
        suffixes.push(input.key(unit.row));
        let last = unit.count.max(1);
        while element < last && rows.len() < capacity {
            if hashed.is_some() && unit.count != 0 {
                // reason: a unit's bytes lie inside its row's payload, past its decoded offset.
                let input = input
                    .bytes(unit.row)
                    .get(offset..unit.bytes.1)
                    .expect("a unit's bytes lie inside its row");
                let (next, rest) = value.append(input, charge)?;
                value = next;
                let end = unit.bytes.1 - rest.len();
                offset = end;
            } else {
                value.append_null(charge)?;
            }
            rows.push(Row {
                key,
                block,
                index: if storage.sequence().is_some() && unit.count != 0 {
                    Some(element)
                } else {
                    None
                },
                hashed,
            });
            element += 1;
        }
        if element == last {
            if offset != unit.bytes.1 {
                return Err(StoreError::UnexpectedBytes);
            }
            (at_unit, typed, consumed) = (at_unit + 1, 0, 0);
        } else {
            (typed, consumed) = (element, offset - unit.bytes.0);
        }
    }
    *at = Position { unit: at_unit, typed, consumed };
    Ok((value, suffixes, rows))
}

impl Typed {
    /// The next typed batch, or `None` past the last unit.
    pub(crate) fn batch(&mut self, charge: &mut Charge) -> Result<Option<RecordBatch>, StoreError> {
        if self.at.unit == self.units.len() {
            return Ok(None);
        }
        let (capacity, bytes) = extent(&self.units, self.limit, &self.at);
        charge.grow(capacity * (size_of::<Row>() + size_of::<&[u8]>() + 32))?;
        let program = match &self.value_paths {
            Some(selection) => selection.program(),
            None => self.storage.value(),
        };
        let value = program.decoder(capacity, bytes, charge)?;
        let (value, suffixes, rows) =
            fill(&self.units, &self.input, &self.storage, capacity, &mut self.at, value, charge)?;
        self.assemble(value, &suffixes, &rows, charge).map(Some)
    }

    /// The typed batch of `rows`, whose values `value` decoded and whose keys end in `suffixes`.
    fn assemble(
        &self,
        value: Decoder<'_, '_>,
        suffixes: &[&[u8]],
        rows: &[Row],
        charge: &mut Charge,
    ) -> Result<RecordBatch, StoreError> {
        let Self {
            storage,
            fields,
            input,
            columns: selected,
            limit: _,
            units: _,
            value_paths: _,
            at: _,
        } = self;
        let value = value.finish(charge)?;
        let keys = KeyBatch::new(storage.keys(), storage.hashers(), suffixes, charge)?;
        let indices = admitted_key_indices(&keys, selected.as_deref(), storage, charge, rows)?;
        let full = storage.fields();
        let count = match selected.as_deref() {
            Some(columns) => columns.len(),
            None => full.fields().len(),
        };
        let mut columns = Vec::with_capacity(count);
        for position in 0..count {
            let index = match selected.as_deref() {
                // reason: `position` is below the number of selected columns.
                Some(chosen) => {
                    *chosen.get(position).expect("a column position is below the count")
                }
                None => position,
            };
            if index < storage.hashers().len() {
                // reason: Storage's fields and KeyBatch have the same metadata-validated key roots.
                let (_, column) = keys.columns().nth(index).expect("metadata key root exists");
                // reason: the key-root branch above requested the repetition indices.
                columns.push(take(
                    column.as_ref(),
                    indices.as_ref().expect("selected key needs indices"),
                    None,
                )?);
                continue;
            }
            columns.push(match full.field(index).name().as_str() {
                "index" => Arc::new(UInt32Array::from_iter(rows.iter().map(|row| row.index))),
                "block" => {
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.block)))
                }
                "hashed" => Arc::new(BooleanArray::from_iter(rows.iter().map(|row| row.hashed))),
                "value" => Arc::clone(value.value()),
                _ => unreachable!(
                    "the field names come from the schema the store declared for the batch"
                ),
            });
        }
        if matches!(input, Input::Native { rows: _, prefix: _ }) {
            // reason: `fields` holds one field for each selected column, and `columns` one array.
            for (column, field) in columns.iter_mut().zip(fields.fields()) {
                charge.grow(crate::schema::view_bytes(column.as_ref())?)?;
                *column = arrow::compute::cast(column, field.data_type())?;
            }
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(fields),
            columns,
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?)
    }
}

/// Admits the repeated key columns that `selected` keeps, and returns the key position of each of
/// `rows` when a key column is selected.
fn admitted_key_indices(
    keys: &KeyBatch<'_>,
    selected: Option<&[usize]>,
    storage: &Storage,
    charge: &mut Charge,
    rows: &[Row],
) -> Result<Option<UInt32Array>, StoreError> {
    let mut key_bytes = 0_usize;
    for (index, (_, column)) in keys.columns().enumerate() {
        if selected.is_none_or(|columns| columns.contains(&index)) {
            let sum = key_bytes.checked_add(column.get_array_memory_size());
            let Some(sum) = sum else { return Err(StoreError::SizeOverflow) };
            key_bytes = sum;
        }
    }
    let Some(repeated) = key_bytes.checked_mul(rows.len()) else {
        return Err(StoreError::SizeOverflow);
    };
    charge.grow(repeated)?;
    if selected.is_none_or(|columns| columns.iter().any(|&index| index < storage.hashers().len())) {
        // reason: a key position is below the batch's row count, which a batch bounds in 32 bits.
        Ok(Some(UInt32Array::from_iter_values(
            rows.iter().map(|row| u32::try_from(row.key).expect("a key position fits in 32 bits")),
        )))
    } else {
        Ok(None)
    }
}

fn push<T>(rows: &mut Vec<T>, row: T, charge: &mut Charge) -> Result<(), StoreError> {
    if rows.len() == rows.capacity() {
        let old = rows.capacity();
        let Some(doubled) = old.checked_mul(2) else { return Err(StoreError::SizeOverflow) };
        let capacity = doubled.max(1);
        let size = size_of::<T>();
        let Some(bytes) = capacity.checked_mul(size) else { return Err(StoreError::SizeOverflow) };
        charge.grow(bytes)?;
        let additional = capacity - rows.len();
        let Ok(()) = rows.try_reserve_exact(additional) else {
            return Err(StoreError::OutOfMemory);
        };
        charge.shrink(old * size_of::<T>());
    }
    rows.push(row);
    Ok(())
}

fn slot<'map, T>(
    map: &'map mut BTreeMap<Entry, Vec<T>>,
    entry: &Entry,
    charge: &mut Charge,
) -> Result<&'map mut Vec<T>, StoreError> {
    if !map.contains_key(entry) {
        let tree = crate::availability::tree_bytes::<(Entry, Vec<T>)>(1)?;
        let named = crate::availability::entry_bytes(entry)?;
        let Some(bytes) = tree.checked_add(named) else { return Err(StoreError::SizeOverflow) };
        charge.grow(bytes)?;
        let _ = map.insert(entry.clone(), Vec::new());
    }
    // reason: the vacant branch inserts this entry before lookup.
    Ok(map.get_mut(entry).expect("the schema entry was inserted"))
}

/// The entries a typing writes schemas for.
#[derive(Clone, Copy)]
pub(crate) struct Typing<'entries> {
    /// The entries to type.
    pub entries: &'entries BTreeSet<Entry>,
    /// The index entries to type, every index when none.
    pub indices: Option<&'entries BTreeSet<Entry>>,
}

pub(crate) fn schemas(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    selection: Typing<'_>,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Schemas, Indices, Charge), StoreError> {
    let (typed, _typed) = history::typed_in(store, current, blocks.clone(), None, budget)?;
    declared(store, selection, blocks, &typed, budget)
}

/// The schemas typing `blocks`: genesis by its own code, and each block by the code that executed
/// it, whose metadata is derived where `runtimes/2` lacks it on the instance that executed the
/// run's last block in `blocks`, under the `:heappages` that `heap_pages` reads at its parent.
pub(crate) fn prepared(
    store: &Store,
    state: &[crate::code::Run],
    execution: &[crate::code::Run],
    heap_pages: impl Fn(u32) -> Result<Option<u64>, StoreError>,
    entries: &BTreeSet<Entry>,
    blocks: RangeInclusive<u32>,
) -> Result<(Schemas, Indices), StoreError> {
    let selection = Typing { entries, indices: None };
    let mut typed = Vec::new();
    if blocks.contains(&0) {
        let selected =
            state.iter().find(|run| run.states.contains(&0)).and_then(|run| run.selection.as_ref());
        let metadata = metadata_of(selected, None, selection, &heap_pages)?;
        if typed.try_reserve(1).is_err() {
            return Err(StoreError::OutOfMemory);
        }
        typed.push((0..=0, metadata, CallContext::Offchain));
    }
    for crate::code::Run { states: range, selection: selected } in execution {
        let start = range.start().saturating_add(1).max(*blocks.start());
        let end = range.end().saturating_add(1).min(*blocks.end());
        if start <= end {
            let metadata = metadata_of(
                selected.as_ref(),
                crate::code::execution(end),
                selection,
                &heap_pages,
            )?;
            if typed.try_reserve(1).is_err() {
                return Err(StoreError::OutOfMemory);
            }
            typed.push((start..=end, metadata, CallContext::Onchain));
        }
    }
    let (schemas, indices, _) = declared(store, selection, blocks, &typed, None)?;
    Ok((schemas, indices))
}

/// Whether one of `entries` is typed by metadata.
fn needs_types(entries: &BTreeSet<Entry>) -> bool {
    entries.iter().any(|entry| matches!(entry, Entry::Extrinsics | Entry::Main(Key::Prefix(_))))
}

/// The metadata of the code `selected` names, none when there is no code or no entry needs the
/// metadata and the code has no metadata API; derived under the `:heappages` at `executed`'s
/// parent when `executed` names one.
fn metadata_of(
    selected: Option<&crate::code::Selection>,
    executed: Option<u32>,
    selection: Typing<'_>,
    heap_pages: &impl Fn(u32) -> Result<Option<u64>, StoreError>,
) -> Result<Option<crate::runtime::Metadata>, StoreError> {
    let Some(selected) = selected else { return Ok(None) };
    if !needs_types(selection.entries)
        && selection.indices.is_none()
        && selected
            .code()
            .version()
            .api_version(&sp_crypto_hashing::blake2_64(b"Metadata"))
            .is_none()
    {
        return Ok(None);
    }
    match executed {
        Some(parent) => selected.code().executed_metadata(|| heap_pages(parent)),
        None => selected.code().metadata(),
    }
    .map(Some)
}

/// The schema `entry` takes from `prepared`'s metadata, none without metadata.
fn file_schema(
    store: &Store,
    prepared: Option<&crate::runtime::Metadata>,
    entry: &Entry,
) -> Result<Option<FileSchema>, StoreError> {
    let Some(metadata) = prepared else { return Ok(None) };
    let identity = metadata.identity();
    if matches!(entry, Entry::Extrinsics) {
        let table = store.runtimes().table(&identity, || Ok(Some(metadata.clone())))?;
        Ok(table.map(|table| FileSchema::Extrinsics { table }))
    } else {
        let storage = store.runtimes().storage(&identity, entry, || Ok(Some(metadata.clone())))?;
        Ok(storage.map(FileSchema::Storage))
    }
}

/// The ranges of a new index entry, each with its sources when it has any.
type NewRanges = Vec<(RangeInclusive<u32>, Option<index::Sources>)>;

/// The ranges of an index entry first seen in `range`: unsourced before it within `blocks`, then
/// sourced by `sources`.
fn new_ranges(
    blocks: &RangeInclusive<u32>,
    range: &RangeInclusive<u32>,
    sources: index::Sources,
    charge: &mut Charge,
) -> Result<NewRanges, StoreError> {
    let mut ranges = Vec::new();
    if blocks.start() < range.start() {
        push(&mut ranges, (*blocks.start()..=*range.start() - 1, None), charge)?;
    }
    push(&mut ranges, (range.clone(), Some(sources)), charge)?;
    Ok(ranges)
}

/// The entries of `entries` that a range typed by metadata writes schemas for.
fn wanted_entries(
    entries: &BTreeSet<Entry>,
    context: CallContext,
    workspace: &mut Charge,
) -> Result<Vec<Entry>, StoreError> {
    let genesis = matches!(context, CallContext::Offchain);
    let mut wanted = Vec::new();
    for entry in entries.iter().filter(|entry| match entry {
        Entry::Extrinsics => !genesis,
        Entry::Main(Key::Prefix(_)) => true,
        Entry::Main(Key::Short(_) | Key::ChildRoots) | Entry::Child(_) | Entry::Index(_) => false,
    }) {
        workspace.grow(crate::availability::entry_bytes(entry)?)?;
        push(&mut wanted, entry.clone(), workspace)?;
    }
    Ok(wanted)
}

/// Adds the entries `dependencies` name, and the code and child prefix they need, to `entries`,
/// and to `wanted` where a schema is written for them.
fn depend<'entry>(
    dependencies: impl IntoIterator<Item = &'entry Entry>,
    entries: &mut BTreeSet<Entry>,
    wanted: &mut Vec<Entry>,
    workspace: &mut Charge,
    temporary: &mut Charge,
) -> Result<(), StoreError> {
    let mut dependencies = crate::availability::entries(dependencies, workspace)?;
    if !dependencies.is_empty() {
        workspace.grow(sp_storage::well_known_keys::CODE.len())?;
        crate::availability::insert(
            &mut dependencies,
            &Entry::Main(Entry::of(sp_storage::well_known_keys::CODE).into_owned()),
            workspace,
        )?;
        if dependencies.iter().any(|entry| matches!(entry, Entry::Child(_))) {
            crate::availability::insert(
                &mut dependencies,
                &Entry::Main(
                    Entry::of(sp_storage::well_known_keys::DEFAULT_CHILD_STORAGE_KEY_PREFIX)
                        .into_owned(),
                ),
                workspace,
            )?;
        }
    }
    for source in &dependencies {
        if entries.contains(source) {
            continue;
        }
        crate::availability::insert(entries, source, temporary)?;
        if matches!(source, Entry::Main(Key::Prefix(_))) {
            workspace.grow(crate::availability::entry_bytes(source)?)?;
            push(wanted, source.clone(), workspace)?;
        }
    }
    Ok(())
}

fn declared(
    store: &Store,
    selection: Typing<'_>,
    blocks: RangeInclusive<u32>,
    typed: &[(RangeInclusive<u32>, Option<crate::runtime::Metadata>, CallContext)],
    budget: Option<&Arc<Budget>>,
) -> Result<(Schemas, Indices, Charge), StoreError> {
    let Typing { entries, indices: selected } = selection;
    let mut temporary = crate::import::charge(budget, 0)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let mut entries = crate::availability::entries(entries, &mut temporary)?;
    let mut sources = Schemas::new();
    let mut indices = Indices::new();
    for entry in selected.into_iter().flatten().filter(|entry| matches!(entry, Entry::Index(_))) {
        let _ = slot(&mut indices, entry, &mut charge)?;
    }
    let indexed = selected.is_none() || !indices.is_empty();
    if !needs_types(&entries) && !indexed {
        return Ok((sources, indices, charge));
    }
    for (range, metadata, context) in typed {
        let mut workspace = crate::import::charge(budget, 0)?;
        if range.contains(&0) && entries.contains(&Entry::Extrinsics) {
            push(slot(&mut sources, &Entry::Extrinsics, &mut charge)?, (0..=0, None), &mut charge)?;
        }
        let mut wanted = wanted_entries(&entries, *context, &mut workspace)?;
        let prepared = metadata
            .as_ref()
            .filter(|metadata| shukuzo_core::schema::registry(&metadata.original().1).is_some());
        let mut current_charge = crate::import::charge(budget, 0)?;
        let mut current = match (prepared, indexed) {
            (Some(described), true) => index::schemas(
                store.runtimes(),
                described,
                store.chain().extension(),
                selected,
                &mut current_charge,
            )?,
            (None, _) | (Some(_), false) => BTreeMap::new(),
        };
        depend(
            current.values().flat_map(|schemas| schemas.keys()),
            &mut entries,
            &mut wanted,
            &mut workspace,
            &mut temporary,
        )?;
        for entry in &wanted {
            let schema = file_schema(store, prepared, entry)?;
            push(slot(&mut sources, entry, &mut charge)?, (range.clone(), schema), &mut charge)?;
        }
        if indexed {
            for (entry, ranges) in &mut indices {
                push(ranges, (range.clone(), current.remove(entry)), &mut charge)?;
            }
            for (entry, found) in current {
                let ranges = new_ranges(&blocks, range, found, &mut charge)?;
                charge.grow(crate::availability::tree_bytes::<(
                    Entry,
                    Vec<(RangeInclusive<u32>, Option<index::Sources>)>,
                )>(1)?)?;
                let _ = indices.insert(entry, ranges);
            }
            charge.absorb(current_charge);
        }
    }
    for ranges in sources.values_mut() {
        ranges.sort_unstable_by_key(|(range, _)| *range.start());
    }
    Ok((sources, indices, charge))
}

#[cfg(test)]
pub(crate) mod tests;
