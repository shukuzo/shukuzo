use crate::code::declared::Runtime;
use crate::code::declared::reader::Point;
use crate::code::history;
use crate::import::index;
use crate::schema::{Batches, ExtrinsicBatches, Selected, Storage};
use crate::{Store, StoreError};
use arrow::array::cast::AsArray as _;
use arrow::array::{Array as _, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow::datatypes::SchemaRef;
use shukuzo_core::memory::{Budget, Charge};
use shukuzo_core::merkle::{Entry, StorageBytes};

use shukuzo_core::decode::program::{Decoder, Program};
use shukuzo_core::extrinsic::table::{Selection, Signer, Table};
use shukuzo_core::storage::KeyBatch;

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

pub(crate) type BodyRun = (RangeInclusive<u32>, Option<Arc<Signer>>);
pub(crate) type Indices = BTreeMap<Entry, Ranges>;
/// The coordinates of a decoded storage item.
struct Row {
    block: u32,
    hashed: Option<bool>,
}

pub(crate) fn storage_batch(
    batch: RecordBatch,
    storage: &Arc<Storage>,
    columns: Option<&[usize]>,
    value: Option<Arc<Selected>>,
    mut charge: Charge,
) -> Result<Batches<'static>, StoreError> {
    let projection =
        StorageProjection::new(storage, columns, value, ArrowShape::Columns, charge.split(0))?;
    let typed = projection.decoder(Input::Batch(batch), None);
    Ok(Batches::new(typed, charge))
}

#[derive(Clone, Copy)]
pub(crate) enum ArrowShape {
    Columns,
    Views,
}

#[derive(Debug, Clone, Copy)]
enum StorageColumn {
    Key(usize),
    Block,
    Hashed,
    Value,
}

const _: () = assert!(size_of::<StorageColumn>() <= 16, "a projection holds one slot per column");

/// The native schema and column mapping of one storage declaration's projection.
#[derive(Debug)]
pub struct StorageProjection {
    storage: Arc<Storage>,
    fields: SchemaRef,
    columns: Vec<StorageColumn>,
    keys: Vec<bool>,
    value: Option<Arc<Selected>>,
    values: bool,
    limit: usize,
    views: bool,
    _charge: Charge,
}

impl StorageProjection {
    pub(crate) fn new(
        storage: &Arc<Storage>,
        columns: Option<&[usize]>,
        value: Option<Arc<Selected>>,
        shape: ArrowShape,
        mut charge: Charge,
    ) -> Result<Arc<Self>, StoreError> {
        let views = matches!(shape, ArrowShape::Views);
        let full = storage.fields();
        let key_count = storage.hashers().len();
        let count = match columns {
            Some(columns) => columns.len(),
            None => full.fields().len(),
        };
        charge.grow(size_of::<Self>() + count * size_of::<StorageColumn>() + key_count)?;
        if views || columns.is_some() || value.is_some() {
            charge.grow(full.fields().size())?;
        }
        let fields = storage.selected_fields(columns, value.as_deref())?;
        let fields = if views {
            Arc::new(arrow::datatypes::Schema::new_with_metadata(
                fields
                    .fields()
                    .iter()
                    .map(|field| shukuzo_core::schema::view(field))
                    .collect::<Vec<_>>(),
                fields.metadata().clone(),
            ))
        } else {
            fields
        };
        let mut keys = vec![false; key_count];
        let mut values = false;
        let mut slots = Vec::with_capacity(count);
        for position in 0..count {
            let index = match columns {
                Some(columns) => *columns.get(position).expect("a selected column has a position"),
                None => position,
            };
            let slot = if let Some(key) = keys.get_mut(index) {
                *key = true;
                StorageColumn::Key(index)
            } else {
                match full.field(index).name().as_str() {
                    "block" => StorageColumn::Block,
                    "hashed" => StorageColumn::Hashed,
                    "value" => {
                        values = true;
                        StorageColumn::Value
                    }
                    _ => unreachable!("the storage declaration names these columns"),
                }
            };
            slots.push(slot);
        }
        let limit = crate::schema::batch_rows(&fields);
        Ok(Arc::new(Self {
            storage: Arc::clone(storage),
            fields,
            columns: slots,
            keys,
            value,
            values,
            limit,
            views,
            _charge: charge,
        }))
    }

    /// Decodes borrowed versions in windows bounded by `limit` and the projection's shape.
    pub fn versions<'rows>(
        self: &Arc<Self>,
        rows: &'rows [crate::file::Version<'rows>],
        entry: &Entry,
        limit: Option<core::num::NonZeroUsize>,
        charge: Charge,
    ) -> Result<Batches<'rows>, StoreError> {
        let prefix = prefix(entry);
        if rows.iter().any(|row| !row.key.starts_with(prefix)) {
            return Err(StoreError::UnexpectedKey);
        }
        let typed = self.decoder(Input::Borrowed { rows, prefix: prefix.len() }, limit);
        Ok(Batches::new(typed, charge))
    }

    fn decoder<'rows>(
        self: &Arc<Self>,
        input: Input<'rows>,
        limit: Option<core::num::NonZeroUsize>,
    ) -> Typed<'rows> {
        let limit = match limit {
            Some(limit) => limit.get().min(self.limit),
            None => self.limit,
        };
        Typed { projection: Arc::clone(self), limit, input, at: 0 }
    }

    fn program(&self) -> &Program {
        match &self.value {
            Some(selection) if self.values => selection.program(),
            Some(_) | None => self.storage.value(),
        }
    }

    fn assemble(
        &self,
        value: Option<Decoder<'_, '_>>,
        suffixes: &[&[u8]],
        rows: &[Row],
        charge: &mut Charge,
    ) -> Result<RecordBatch, StoreError> {
        let value = value.map(|value| value.finish(charge)).transpose()?;
        let storage = &self.storage;
        let keys = KeyBatch::selected(
            storage.keys(),
            storage.hashers(),
            suffixes,
            Some(&self.keys),
            charge,
        )?;
        let mut columns = Vec::with_capacity(self.columns.len());
        for &slot in &self.columns {
            columns.push(match slot {
                StorageColumn::Key(index) => {
                    Arc::clone(keys.column(index).expect("a selected key has a column"))
                }
                StorageColumn::Block => {
                    Arc::new(UInt32Array::from_iter_values(rows.iter().map(|row| row.block)))
                }
                StorageColumn::Hashed => {
                    Arc::new(BooleanArray::from_iter(rows.iter().map(|row| row.hashed)))
                }
                StorageColumn::Value => {
                    Arc::clone(value.as_ref().expect("the selected value has a column").value())
                }
            });
        }
        if self.views {
            // reason: each projected field has one mapped column.
            for (column, field) in columns.iter_mut().zip(self.fields.fields()) {
                charge.grow(crate::schema::view_bytes(column.as_ref())?)?;
                *column = arrow::compute::cast(column, field.data_type())?;
            }
        }
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.fields),
            columns,
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows.len())),
        )?)
    }
}

fn prefix(entry: &Entry) -> &[u8] {
    match entry {
        Entry::Main(key) => key.bytes(),
        Entry::Child(_) | Entry::Extrinsics | Entry::Index(_) => &[],
    }
}

pub(crate) fn extrinsics_batch(
    batch: RecordBatch,
    table: &Arc<Table>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    mut charge: Charge,
) -> Result<ExtrinsicBatches<'static>, StoreError> {
    let projection = BodyProjection::new(table, columns, value, charge.split(0))?;
    Ok(projection.batches(batch, charge))
}

/// A body declaration with its selected columns and native Arrow shape.
#[derive(Debug)]
pub struct BodyProjection {
    table: Arc<Table>,
    fields: SchemaRef,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    limit: usize,
    _charge: Charge,
}

impl BodyProjection {
    /// One retained offset entry per extrinsic (including an empty body's marker).
    pub const PART_BYTES: usize = size_of::<BodyPart>();

    pub(crate) fn new(
        table: &Arc<Table>,
        columns: Option<Arc<[usize]>>,
        value: Option<Arc<Selected>>,
        mut charge: Charge,
    ) -> Result<Arc<Self>, StoreError> {
        charge.grow(
            size_of::<Self>()
                + size_of::<arrow::datatypes::Schema>()
                + EXTRINSIC_COLUMNS
                    * (size_of::<arrow::datatypes::Field>() + 4 * size_of::<usize>()),
        )?;
        let fields =
            crate::schema::extrinsics_selected_fields(table, columns.as_deref(), value.as_deref())?;
        let value = if columns.as_ref().is_some_and(|columns| !columns.contains(&RAW_VALUE)) {
            let selected = Selected::extrinsics(table, &[])?;
            charge.grow(selected.size())?;
            Some(Arc::new(selected))
        } else {
            value
        };
        let limit = crate::schema::batch_rows(&fields);
        Ok(Arc::new(Self {
            table: Arc::clone(table),
            fields,
            columns,
            value,
            limit,
            _charge: charge,
        }))
    }

    /// Decodes an internally validated raw body batch using the prepared declaration.
    pub fn batches(
        self: &Arc<Self>,
        batch: RecordBatch,
        charge: Charge,
    ) -> ExtrinsicBatches<'static> {
        let count = batch.num_rows();
        self.windows(BodyInput::Arrow(batch), count, charge)
    }

    /// Decodes borrowed body versions, with no intermediate binary column.
    pub fn versions<'input>(
        self: &Arc<Self>,
        versions: &'input [crate::file::Version<'input>],
        empty: crate::import::Empty,
        mut charge: Charge,
    ) -> Result<ExtrinsicBatches<'input>, StoreError> {
        let mut slots = 0_usize;
        for version in versions {
            let left = version.extrinsics()?.left();
            let Ok(left) = usize::try_from(left) else { return Err(StoreError::CountOverflow) };
            slots = slots.checked_add(left).ok_or(StoreError::CountOverflow)?;
        }
        let mut mapped = charge.split(0);
        mapped.grow(slots.checked_mul(Self::PART_BYTES).ok_or(StoreError::SizeOverflow)?)?;
        let mut parts = Vec::with_capacity(slots);
        for (source, version) in versions.iter().enumerate() {
            let mut extrinsics = version.extrinsics()?;
            loop {
                let start = extrinsics.offset();
                let Some(next) = extrinsics.next() else { break };
                let next = next?;
                if next.ordinal.is_some() || empty == crate::import::Empty::Include {
                    parts.push(BodyPart {
                        source,
                        ordinal: next.ordinal,
                        hashed: next.hashed,
                        start,
                        end: start + next.encoded.len(),
                    });
                }
            }
        }
        let count = parts.len();
        let input = BodyInput::Versions { versions, parts, _charge: mapped };
        Ok(self.windows(input, count, charge))
    }

    fn windows<'input>(
        self: &Arc<Self>,
        input: BodyInput<'input>,
        count: usize,
        charge: Charge,
    ) -> ExtrinsicBatches<'input> {
        ExtrinsicBatches::new(
            Windows { input, projection: Arc::clone(self), count, start: 0 },
            charge,
        )
    }
}

struct BodyPart {
    source: usize,
    ordinal: Option<u32>,
    hashed: bool,
    start: usize,
    end: usize,
}

const _: () =
    assert!(size_of::<BodyPart>() <= 40, "each extrinsic has one entry in its body window");

enum BodyInput<'input> {
    Arrow(RecordBatch),
    Versions {
        versions: &'input [crate::file::Version<'input>],
        parts: Vec<BodyPart>,
        _charge: Charge,
    },
}

impl BodyInput<'_> {
    fn part(&self, index: usize) -> Body<'_> {
        match self {
            Self::Arrow(batch) => body_of(batch, index),
            Self::Versions { versions, parts, _charge: _ } => {
                let part = parts.get(index).expect("a body part lies inside its window");
                let version =
                    versions.get(part.source).expect("a body part's source holds its bytes");
                let body = part.ordinal.map(|_| {
                    version
                        .value
                        .and_then(|value| value.bytes.get(part.start..part.end))
                        .expect("the body walk checked its bytes")
                });
                Body { index: part.ordinal, block: version.block, hashed: Some(part.hashed), body }
            }
        }
    }
}

/// The extrinsics of one batch, cut into windows of at most the shape's batch limit.
pub(crate) struct Windows<'input> {
    input: BodyInput<'input>,
    projection: Arc<BodyProjection>,
    count: usize,
    start: usize,
}

impl Windows<'_> {
    /// The typed rows of the next window, or `None` past the last row.
    pub(crate) fn window(
        &mut self,
        charge: &mut Charge,
    ) -> Option<Result<RecordBatch, StoreError>> {
        let start = self.start;
        if start >= self.count {
            return None;
        }
        self.start = start.saturating_add(self.projection.limit).min(self.count);
        Some(self.batch(start..self.start, charge))
    }

    fn batch(
        &self,
        rows: core::ops::Range<usize>,
        charge: &mut Charge,
    ) -> Result<RecordBatch, StoreError> {
        charge.grow(rows.len() * size_of::<Body<'_>>())?;
        let parts: Vec<_> = rows.map(|index| self.input.part(index)).collect();
        let projection = &self.projection;
        extrinsic_parts(
            &parts,
            &projection.table,
            &projection.fields,
            projection.columns.as_deref(),
            projection.value.as_deref().map(Selected::selection),
            charge,
        )
    }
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

/// Raw storage items in their source order.
enum Input<'rows> {
    Batch(RecordBatch),
    Borrowed { rows: &'rows [crate::file::Version<'rows>], prefix: usize },
}

impl Input<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Batch(batch) => batch.num_rows(),
            Self::Borrowed { rows, prefix: _ } => rows.len(),
        }
    }

    fn value(&self, row: usize) -> Option<StorageBytes<&[u8]>> {
        match self {
            Self::Batch(batch) => {
                let values = batch.column(RAW_VALUE).as_binary::<i32>();
                if values.is_null(row) {
                    return None;
                }
                Some(StorageBytes {
                    hashed: batch.column(RAW_HASHED).as_boolean().value(row),
                    bytes: values.value(row),
                })
            }
            Self::Borrowed { rows, prefix: _ } => version(rows, row).value,
        }
    }

    fn key(&self, row: usize) -> &[u8] {
        match self {
            Self::Batch(batch) => batch.column(RAW_KEY).as_binary::<i32>().value(row),
            Self::Borrowed { rows, prefix } => version(rows, row)
                .key
                .get(*prefix..)
                .expect("a borrowed key holds its entry's prefix"),
        }
    }

    fn block(&self, row: usize) -> u32 {
        match self {
            Self::Batch(batch) => {
                batch.column(RAW_BLOCK).as_primitive::<arrow::datatypes::UInt32Type>().value(row)
            }
            Self::Borrowed { rows, prefix: _ } => version(rows, row).block,
        }
    }

    fn bytes(&self, row: usize) -> usize {
        match self {
            Self::Batch(batch) => batch.column(RAW_VALUE).as_binary::<i32>().value(row).len(),
            Self::Borrowed { rows, prefix: _ } => {
                <crate::file::Row as crate::file::raw::StorageRow>::payload_bytes(
                    version(rows, row).value,
                )
            }
        }
    }
}

fn version<'rows>(
    rows: &'rows [crate::file::Version<'rows>],
    row: usize,
) -> &'rows crate::file::Version<'rows> {
    // reason: the decoder visits only positions below the input length.
    rows.get(row).expect("a version is below the input's length")
}

/// Typed storage items in input order, one bounded Arrow batch at a time.
pub(crate) struct Typed<'rows> {
    projection: Arc<StorageProjection>,
    limit: usize,
    input: Input<'rows>,
    at: usize,
}

impl Typed<'_> {
    /// The next typed batch, or none past the last storage item.
    pub(crate) fn batch(&mut self, charge: &mut Charge) -> Result<Option<RecordBatch>, StoreError> {
        let capacity = (self.input.len() - self.at).min(self.limit);
        if capacity == 0 {
            return Ok(None);
        }
        let end = self.at + capacity;
        charge.grow(capacity * (size_of::<Row>() + size_of::<&[u8]>() + 32))?;
        let projection = &self.projection;
        let program = projection.program();
        let mut value = if projection.values {
            let bytes = (self.at..end)
                .fold(0_usize, |bytes, index| bytes.saturating_add(self.input.bytes(index)));
            Some(program.decoder(capacity, bytes, charge)?)
        } else {
            None
        };
        let mut suffixes = Vec::with_capacity(capacity);
        let mut rows = Vec::with_capacity(capacity);
        for index in self.at..end {
            crate::probe::count(crate::probe::Site::ChangesDecoded, 1);
            let stored = self.input.value(index);
            let hashed = match stored {
                Some(StorageBytes { hashed, mut bytes }) => {
                    if let Some(decoder) = value.take() {
                        let (next, rest) = decoder.append(bytes, charge)?;
                        bytes = rest;
                        value = Some(next);
                    } else {
                        program.pass(&mut bytes, &mut charge.split(0))?;
                    }
                    if !bytes.is_empty() {
                        return Err(StoreError::UnexpectedBytes);
                    }
                    Some(hashed)
                }
                None => {
                    if let Some(decoder) = &mut value {
                        decoder.append_null(charge)?;
                    }
                    None
                }
            };
            suffixes.push(self.input.key(index));
            rows.push(Row { block: self.input.block(index), hashed });
        }
        let batch = projection.assemble(value, &suffixes, &rows, charge)?;
        self.at = end;
        Ok(Some(batch))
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

pub(crate) fn schemas(
    store: &Store,
    current: &Arc<crate::store::Committed>,
    selected: Option<&BTreeSet<Entry>>,
    blocks: RangeInclusive<u32>,
    budget: Option<&Arc<Budget>>,
) -> Result<(Vec<BodyRun>, Indices, Charge), StoreError> {
    let mut working = crate::import::charge(budget, 0)?;
    let mut charge = crate::import::charge(budget, 0)?;
    let mut bodies = Vec::new();
    let mut indices = Indices::new();
    for entry in selected.into_iter().flatten().filter(|entry| matches!(entry, Entry::Index(_))) {
        let _ = slot(&mut indices, entry, &mut charge)?;
    }
    if blocks.is_empty() {
        return Ok((bodies, indices, charge));
    }
    let held = history::kept(store.chain(), current, &crate::code::parents(&blocks), &mut working)?;
    let table = current.read.open_table(crate::code::declared::DECLARATIONS)?;
    let prepared = current.read.open_table(crate::runtime::PREPARED)?;
    crate::code::declared::reader::visit(&current.read, &blocks, *blocks.end(), |interval, runtime| {
        let start = (*interval.start()).max(*blocks.start());
        let end = (*interval.end()).min(*blocks.end());
        if start > end {
            return Ok(true);
        }
        for (sub, is_kept) in split_kept(start..=end, &held, &mut working)? {
            let point = match (is_kept, &runtime) {
                (true, Runtime::Read(code)) => {
                    let state = crate::code::state(*sub.start()).0;
                    Some(Point::recorded(
                        &table,
                        &prepared,
                        state,
                        *code,
                        crate::import::charge(budget, 0)?,
                    )?)
                }
                _ => None,
            };
            record_run(
                &blocks,
                sub,
                point,
                selected,
                &mut bodies,
                &mut indices,
                &mut charge,
                budget,
            )?;
        }
        Ok(true)
    })?;
    Ok((bodies, indices, charge))
}

/// The schemas typing `blocks`: genesis by its own code, and each block by the code that executed
/// it, whose metadata is derived where `runtimes/3` lacks it on the instance that executed the
/// run's last block in `blocks`, under the `:heappages` that `heap_pages` reads at its parent.
pub(crate) fn prepared(
    state: &[crate::code::Run],
    execution: &[crate::code::Run],
    heap_pages: impl Fn(u32) -> Result<Option<u64>, StoreError>,
    blocks: RangeInclusive<u32>,
) -> Result<(Vec<BodyRun>, Indices), StoreError> {
    let mut charge = Charge::default();
    let mut bodies = Vec::new();
    let mut indices = Indices::new();
    if blocks.contains(&0) {
        let selected =
            state.iter().find(|run| run.states.contains(&0)).and_then(|run| run.selection.as_ref());
        let point = fresh_point(selected, None, &heap_pages)?;
        record_run(&blocks, 0..=0, point, None, &mut bodies, &mut indices, &mut charge, None)?;
    }
    for crate::code::Run { states: range, selection: selected } in execution {
        let start = range.start().saturating_add(1).max(*blocks.start());
        let end = range.end().saturating_add(1).min(*blocks.end());
        if start <= end {
            let point = fresh_point(selected.as_ref(), crate::code::execution(end), &heap_pages)?;
            record_run(
                &blocks,
                start..=end,
                point,
                None,
                &mut bodies,
                &mut indices,
                &mut charge,
                None,
            )?;
        }
    }
    Ok((bodies, indices))
}

fn fresh_point(
    selected: Option<&crate::code::Selection>,
    executed: Option<u32>,
    heap_pages: &impl Fn(u32) -> Result<Option<u64>, StoreError>,
) -> Result<Option<Point<'static>>, StoreError> {
    let Some(selected) = selected else { return Ok(None) };
    if selected.code().version().api_version(&crate::runtime::METADATA_API).is_none() {
        return Ok(None);
    }
    let metadata = match executed {
        Some(parent) => selected.code().executed_metadata(|| heap_pages(parent)),
        None => selected.code().metadata(),
    }?;
    if metadata.resolution().is_err() {
        return Ok(None);
    }
    Point::fresh(&metadata).map(Some)
}

/// Splits `span` into maximal contiguous sub-ranges whose parent state is kept in `held` or not.
pub(crate) fn split_kept(
    span: RangeInclusive<u32>,
    held: &[RangeInclusive<u32>],
    charge: &mut Charge,
) -> Result<Vec<(RangeInclusive<u32>, bool)>, StoreError> {
    let mut parts = Vec::new();
    let mut cursor = *span.start();
    let end = *span.end();
    for states in held {
        let first = if *states.start() == 0 { 0 } else { states.start().saturating_add(1) };
        let last = states.end().saturating_add(1);
        if last < cursor {
            continue;
        }
        if first > end {
            break;
        }
        if first > cursor {
            push(&mut parts, (cursor..=first - 1, false), charge)?;
            cursor = first;
        }
        let through = last.min(end);
        push(&mut parts, (cursor..=through, true), charge)?;
        let Some(next) = through.checked_add(1) else {
            return Ok(parts);
        };
        cursor = next;
        if cursor > end {
            return Ok(parts);
        }
    }
    if cursor <= end {
        push(&mut parts, (cursor..=end, false), charge)?;
    }
    Ok(parts)
}

/// An index's ranges in block order, each with its sources where the runtime declares any.
pub(crate) type Ranges = Vec<(RangeInclusive<u32>, Option<index::IndexRun>)>;

/// The ranges of an index entry first seen in `range`: unsourced before it within `blocks`, then
/// sourced by `sources`.
fn new_ranges(
    blocks: &RangeInclusive<u32>,
    range: &RangeInclusive<u32>,
    sources: index::IndexRun,
    charge: &mut Charge,
) -> Result<Ranges, StoreError> {
    let mut ranges = Vec::new();
    if blocks.start() < range.start() {
        push(&mut ranges, (*blocks.start()..=*range.start() - 1, None), charge)?;
    }
    push(&mut ranges, (range.clone(), Some(sources)), charge)?;
    Ok(ranges)
}

#[expect(
    clippy::too_many_arguments,
    reason = "one runtime interval updates both body signer runs and index runs under the caller's charge"
)]
fn record_run(
    blocks: &RangeInclusive<u32>,
    range: RangeInclusive<u32>,
    mut point: Option<Point<'_>>,
    selected: Option<&BTreeSet<Entry>>,
    bodies: &mut Vec<BodyRun>,
    indices: &mut Indices,
    charge: &mut Charge,
    budget: Option<&Arc<Budget>>,
) -> Result<(), StoreError> {
    if range.contains(&0) {
        push(bodies, (0..=0, None), charge)?;
        if *range.end() >= 1 {
            let signer = point.as_mut().map(|point| point.signer(charge)).transpose()?.flatten();
            push(bodies, (1..=*range.end(), signer), charge)?;
        }
    } else {
        let signer = point.as_mut().map(|point| point.signer(charge)).transpose()?.flatten();
        push(bodies, (range.clone(), signer), charge)?;
    }
    let indexed = selected.is_none() || !indices.is_empty();
    if indexed {
        let mut current_charge = crate::import::charge(budget, 0)?;
        let mut current = match point.as_mut() {
            Some(point) => {
                match index::schemas(point, selected, &mut current_charge)
                    .map_err(|cause| cause.index_sources(&range))
                {
                    Ok(schemas) => schemas,
                    // Closing cannot certify any index when a source is unknown.
                    Err(StoreError::IndexSources { blocks: _, cause: _ }) if selected.is_none() => {
                        BTreeMap::new()
                    }
                    Err(error) => return Err(error),
                }
            }
            None => BTreeMap::new(),
        };
        for (entry, ranges) in indices.iter_mut() {
            push(ranges, (range.clone(), current.remove(entry)), charge)?;
        }
        for (entry, found) in current {
            let ranges = new_ranges(blocks, &range, found, charge)?;
            charge.grow(crate::availability::tree_bytes::<(Entry, Ranges)>(1)?)?;
            let _ = indices.insert(entry, ranges);
        }
        charge.absorb(current_charge);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
