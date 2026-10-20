use core::fmt;
use core::ops::RangeInclusive;
use std::sync::Arc;

use arrow::array::{AsArray as _, RecordBatch};
use arrow::datatypes::{DataType, Field, SchemaRef};
use frame_decode::storage::{
    StorageHasher, StorageInfo, StorageInfoError, StorageTypeInfo as _, encode_storage_key_prefix,
};
use frame_metadata::RuntimeMetadata;
use frame_metadata::v14::StorageEntryModifier;
use shukuzo_core::decode::Depth;
use shukuzo_core::decode::program::Program;
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_core::schema;

use crate::StoreError;
use crate::close::changes;

/// The length of a metadata identity and of a storage key prefix, in bytes.
const IDENTITY_BYTES: usize = 32;

/// The number of columns of a raw storage batch.
const RAW_COLUMNS: usize = 4;

pub(crate) mod events;
/// Independently retained Arrow output.
pub mod output;
/// The block timestamp's primitive type, checked against runtime metadata.
pub mod timestamp;

/// Metadata allocated when Arrow casts ordinary binary/string arrays to views. Payload,
/// validity and list-offset buffers remain shared with the source arrays.
pub fn view_bytes(array: &dyn arrow::array::Array) -> Result<usize, StoreError> {
    viewed_bytes(array, Depth::ROOT)
}

fn viewed_bytes(array: &dyn arrow::array::Array, depth: Depth) -> Result<usize, StoreError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "other accepted Arrow types keep their buffers"
    )]
    match array.data_type() {
        DataType::Binary | DataType::Utf8 => {
            let Some(bytes) = array.len().checked_mul(size_of::<u128>()) else {
                return Err(StoreError::SizeOverflow);
            };
            Ok(bytes)
        }
        DataType::Struct(_) => {
            let mut bytes: usize = 0;
            for column in array.as_struct().columns() {
                let inner = viewed_bytes(column.as_ref(), below)?;
                let Some(sum) = bytes.checked_add(inner) else {
                    return Err(StoreError::SizeOverflow);
                };
                bytes = sum;
            }
            Ok(bytes)
        }
        DataType::List(_) => viewed_bytes(array.as_list::<i32>().values().as_ref(), below),
        DataType::FixedSizeList(..) => {
            viewed_bytes(array.as_fixed_size_list().values().as_ref(), below)
        }
        _ => Ok(0),
    }
}

/// A storage declaration: its name, entry, modifier, raw default and native storage information.
#[derive(Debug)]
struct Declared {
    name: String,
    entry: Entry,
    modifier: StorageEntryModifier,
    default: Vec<u8>,
    info: StorageInfo<'static, u32>,
}

const _: () = assert!(
    size_of::<Declared>() <= 1024,
    "a declaration is kept by value in every pallet, so it stays small",
);

/// One pallet's name and storage declarations.
#[derive(Debug)]
pub struct Pallet {
    name: String,
    storage: Vec<Declared>,
}

impl Pallet {
    /// The pallet's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Each storage entry's name, identity and storage information, in declaration order.
    pub fn entries(&self) -> Entries<'_> {
        Entries(self.storage.iter())
    }

    /// The modifier and raw default of `entry`, if this pallet declares it.
    pub fn default(&self, entry: &Entry) -> Option<(StorageEntryModifier, Vec<u8>)> {
        self.storage
            .iter()
            .find(|declaration| &declaration.entry == entry)
            .map(|declaration| (declaration.modifier.clone(), declaration.default.clone()))
    }
}

/// The storage entries of a [`Pallet`], in declaration order.
#[derive(Debug)]
pub struct Entries<'pallet>(core::slice::Iter<'pallet, Declared>);

impl<'pallet> Iterator for Entries<'pallet> {
    type Item = (&'pallet str, &'pallet Entry, &'pallet StorageInfo<'static, u32>);

    fn next(&mut self) -> Option<Self::Item> {
        self.0
            .next()
            .map(|declaration| (declaration.name.as_str(), &declaration.entry, &declaration.info))
    }
}

#[derive(Debug)]
pub(crate) struct Declarations {
    entries: Vec<([u8; IDENTITY_BYTES], Option<u32>)>,
    pallets: Result<Vec<Arc<Pallet>>, StorageInfoError<'static>>,
    outer_event: Option<u32>,
}

impl Declarations {
    /// Each entry's key prefix and, for a plain entry, its value type.
    pub(crate) fn entries(&self) -> &[([u8; IDENTITY_BYTES], Option<u32>)] {
        &self.entries
    }

    /// The pallets' storage declarations, or the error that refused them.
    pub(crate) const fn pallets(&self) -> &Result<Vec<Arc<Pallet>>, StorageInfoError<'static>> {
        &self.pallets
    }

    /// The type of the outer event enum, where the metadata names one.
    pub(crate) const fn outer_event(&self) -> Option<u32> {
        self.outer_event
    }
}

pub(crate) fn declarations(metadata: &RuntimeMetadata) -> Option<Declarations> {
    // The three metadata versions are distinct types with no shared trait over their pallets.
    macro_rules! prepare {
        ($metadata:ident) => {{
            let mut entries = Vec::new();
            let mut pallets = Ok(Vec::new());
            for pallet in &$metadata.pallets {
                let mut declared = Vec::new();
                for storage in &pallet.storage {
                    for raw in &storage.entries {
                        let prefix = encode_storage_key_prefix(&storage.prefix, &raw.name);
                        let entry = Entry::Main(Entry::of(&prefix).into_owned());
                        let plain = match &raw.ty {
                            frame_metadata::v14::StorageEntryType::Plain(value) => Some(value.id),
                            frame_metadata::v14::StorageEntryType::Map {
                                hashers: _,
                                key: _,
                                value: _,
                            } => None,
                        };
                        entries.push((prefix, plain));
                        if pallets.is_err() {
                            continue;
                        }
                        match $metadata.storage_info(&pallet.name, &raw.name) {
                            Ok(info) => declared.push(Declared {
                                name: raw.name.clone(),
                                entry,
                                modifier: raw.modifier.clone(),
                                default: raw.default.clone(),
                                info: info.into_owned(),
                            }),
                            Err(error) => pallets = Err(error.into_owned()),
                        }
                    }
                }
                if let Ok(pallets) = &mut pallets {
                    pallets.push(Arc::new(Pallet { name: pallet.name.clone(), storage: declared }));
                }
            }
            Declarations { entries, pallets, outer_event: None }
        }};
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => Some(prepare!(metadata)),
        RuntimeMetadata::V15(metadata) => {
            let mut declarations = prepare!(metadata);
            declarations.outer_event = Some(metadata.outer_enums.event_enum_ty.id);
            Some(declarations)
        }
        RuntimeMetadata::V16(metadata) => {
            let mut declarations = prepare!(metadata);
            declarations.outer_event = Some(metadata.outer_enums.event_enum_ty.id);
            Some(declarations)
        }
        _ => None,
    }
}

/// The pallets `metadata` declares; `None` when its version has no portable types.
#[cfg(any(test, feature = "testing"))]
pub fn pallets(metadata: &RuntimeMetadata) -> Result<Option<Vec<Arc<Pallet>>>, StoreError> {
    declarations(metadata).map(|declared| declared.pallets.map_err(StoreError::from)).transpose()
}

/// A storage entry's declaration over one run of blocks.
#[derive(Debug)]
pub enum Declaration {
    /// The run's metadata is unavailable at this source state.
    Unavailable(u32),
    /// The run's metadata does not declare the entry.
    Absent,
    /// The run's metadata declares the entry with this schema.
    Storage(Arc<Storage>),
}

/// Which runs [`compatible`] accepts, and which runs it refuses.
#[derive(Debug, Clone, Copy)]
pub enum Ranges {
    /// Every run, refusing any schema change.
    Explicit,
    /// A read at this block, refusing a schema other than the head's.
    Point(u32),
    /// The compatible runs before the first run that is not; newest-first runs give the head's
    /// schema range.
    Contiguous,
}

/// The runs, in start order, whose declaration is compatible with `selected`, as `mode` selects.
pub fn compatible<Runs: Iterator<Item = Result<(RangeInclusive<u32>, Declaration), StoreError>>>(
    selected: Arc<Storage>,
    runs: Runs,
    mode: Ranges,
) -> Result<(Arc<Storage>, Vec<RangeInclusive<u32>>), StoreError> {
    let mut ranges = Vec::new();
    for run in runs {
        let (range, current) = run?;
        match current {
            Declaration::Storage(current) if selected.compatible(&current) => ranges.push(range),
            Declaration::Storage(_) => match mode {
                Ranges::Contiguous => break,
                Ranges::Point(block) => {
                    return Err(StoreError::SchemaMismatch { block });
                }
                Ranges::Explicit => {
                    return Err(StoreError::SchemaMismatch { block: *range.start() });
                }
            },
            Declaration::Unavailable(state) => match mode {
                Ranges::Contiguous if !ranges.is_empty() => break,
                Ranges::Explicit | Ranges::Point(_) | Ranges::Contiguous => {
                    return Err(StoreError::MissingMetadata { block: state });
                }
            },
            Declaration::Absent => match mode {
                Ranges::Contiguous => break,
                Ranges::Explicit | Ranges::Point(_) => {
                    return Err(StoreError::UnknownEntry { block: *range.start() });
                }
            },
        }
    }
    ranges.sort_unstable_by_key(|range| *range.start());
    Ok((selected, ranges))
}

/// The fields of raw storage rows: `key`, block, whether hashed, and `value`.
pub fn raw(key: &str, value: &str) -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new(key, DataType::Binary, false),
        Field::new("block", DataType::UInt32, false),
        Field::new("hashed", DataType::Boolean, true),
        Field::new(value, DataType::Binary, true),
    ]))
}

/// The schema a history file's rows decode with.
#[derive(Debug, Clone)]
pub enum FileSchema {
    /// A storage entry's schema.
    Storage(Arc<Storage>),
    /// Block bodies typed by one runtime's extrinsic table.
    Extrinsics {
        /// The runtime's extrinsic table.
        table: Arc<shukuzo_core::extrinsic::table::Table>,
    },
}

/// Decodes one raw body page using the selected runtime's extrinsic schema.
#[cfg(any(test, feature = "testing"))]
pub fn decode_extrinsics(
    batch: RecordBatch,
    table: &Arc<shukuzo_core::extrinsic::table::Table>,
    charge: Charge,
) -> Result<ExtrinsicBatches, StoreError> {
    decode_extrinsics_selected(batch, table, None, None, charge)
}

/// Value paths of a storage value or an extrinsic with the programs that decode them under one
/// metadata, compiled once for every batch decoded with them.
pub enum Selected {
    /// Paths of a storage entry's value.
    Storage {
        /// The program decoding them.
        program: Program,
    },
    /// Paths of an extrinsic's value.
    Extrinsics {
        /// The programs decoding them.
        selection: shukuzo_core::extrinsic::table::Selection,
    },
}

impl fmt::Debug for Selected {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Selected").field("field", self.field()).finish_non_exhaustive()
    }
}

impl Selected {
    /// `paths` of `storage`'s value, as [`Storage::decode_rows`] decodes them.
    pub fn storage(storage: &Storage, paths: &[Vec<usize>]) -> Result<Self, StoreError> {
        Ok(Self::Storage { program: storage.selected(paths)? })
    }

    /// `paths` of `table`'s extrinsic value, as [`decode_extrinsics_selected`] decodes them.
    pub fn extrinsics(
        table: &shukuzo_core::extrinsic::table::Table,
        paths: &[Vec<usize>],
    ) -> Result<Self, StoreError> {
        Ok(Self::Extrinsics { selection: table.selection(paths)? })
    }

    /// The decoded root field, after selection.
    pub fn field(&self) -> &arrow::datatypes::FieldRef {
        match self {
            Self::Storage { program } => program.field(),
            Self::Extrinsics { selection } => selection.field(),
        }
    }

    pub(crate) fn program(&self) -> &Program {
        match self {
            Self::Storage { program, .. } => program,
            // reason: the caller asks a decoder only for the selection it was built for.
            Self::Extrinsics { selection: _ } => unreachable!("a storage decoder"),
        }
    }

    pub(crate) fn selection(&self) -> &shukuzo_core::extrinsic::table::Selection {
        match self {
            Self::Extrinsics { selection, .. } => selection,
            // reason: the caller asks a decoder only for the selection it was built for.
            Self::Storage { program: _ } => unreachable!("an extrinsic decoder"),
        }
    }
}

/// Iterator over the typed batches of one body page, returned by [`decode_extrinsics_selected`].
pub struct ExtrinsicBatches {
    windows: changes::Windows,
    charge: Charge,
}

impl ExtrinsicBatches {
    pub(crate) const fn new(windows: changes::Windows, charge: Charge) -> Self {
        Self { windows, charge }
    }

    /// Decodes one batch into its caller's output charge. The caller retains that charge
    /// across any projection sharing the batch's buffers.
    pub fn read(&mut self, output: &mut Charge) -> Result<Option<RecordBatch>, StoreError> {
        self.windows.window(output).transpose()
    }
}

impl fmt::Debug for ExtrinsicBatches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExtrinsicBatches").finish_non_exhaustive()
    }
}

impl Iterator for ExtrinsicBatches {
    type Item = Result<RecordBatch, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut output = self.charge.split(0);
        match self.read(&mut output) {
            Ok(Some(batch)) => Some(output::export(batch, output)),
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        }
    }
}

/// Decodes the selected body columns directly, skipping unselected value fields by type.
pub fn decode_extrinsics_selected(
    batch: RecordBatch,
    table: &Arc<shukuzo_core::extrinsic::table::Table>,
    columns: Option<Arc<[usize]>>,
    value: Option<Arc<Selected>>,
    charge: Charge,
) -> Result<ExtrinsicBatches, StoreError> {
    let fields = bodies(None);
    if batch.schema().fields() != fields.fields() {
        return Err(StoreError::InvalidColumns);
    }
    changes::extrinsics_batch(batch, table, columns, value, charge)
}

/// Rows scheduled by the fixed decoder, view and queued-output slots, including validity.
///
/// Each wide enum row holds every variant's slots. Workspace and variable payloads remain
/// admitted independently of this `BATCH_BYTES` scheduling allowance.
pub fn batch_rows(fields: &SchemaRef) -> usize {
    const BATCH_ROWS: usize = 1024;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    fn width(data_type: &DataType, depth: Depth) -> usize {
        let below = depth.descend().expect("a schema's column nests within the walk budget");
        match data_type {
            DataType::Struct(fields) => {
                1 + fields.iter().map(|field| width(field.data_type(), below)).sum::<usize>()
            }
            DataType::FixedSizeList(field, length) => {
                let length = usize::try_from(*length).expect("a list length is not negative");
                1 + length * width(field.data_type(), below)
            }
            DataType::FixedSizeBinary(length) => {
                usize::try_from(*length).expect("a binary length is not negative") + 1
            }
            DataType::List(_) => 5,
            DataType::Binary | DataType::Utf8 | DataType::BinaryView | DataType::Utf8View => 17,
            DataType::Boolean => 1,
            DataType::Null => 0,
            // reason: `core::schema` builds only the types above and fixed-width primitives.
            other => other.primitive_width().expect("a stored column's type is fixed-width") + 1,
        }
    }
    let width: usize =
        fields.fields().iter().map(|field| width(field.data_type(), Depth::ROOT)).sum();
    // reason: reserve decoder capacity, view descriptors and the bounded output within BATCH_BYTES.
    (crate::import::BATCH_BYTES / 8 / width.max(1)).clamp(1, BATCH_ROWS)
}

/// Declares the exact fields emitted by selected body decoding.
pub fn extrinsics_selected_fields(
    table: &shukuzo_core::extrinsic::table::Table,
    columns: Option<&[usize]>,
    value: Option<&Selected>,
) -> Result<SchemaRef, StoreError> {
    let field = match value {
        Some(value) if columns.is_none_or(|columns| columns.contains(&3)) => {
            Arc::clone(value.field())
        }
        Some(_) | None => Arc::clone(table.field()),
    };
    let fields = extrinsics(&field);
    Ok(Arc::new(match columns {
        Some(columns) => fields.project(columns)?,
        None => fields.as_ref().clone(),
    }))
}

/// The Arrow schema of one storage entry's history under one runtime's metadata.
pub struct Storage {
    types: schema::Schema,
    info: StorageInfo<'static, u32>,
    hashers: Vec<StorageHasher>,
    sequence: Option<usize>,
    fields: SchemaRef,
    /// One whole program per key part and the value, built with the schema.
    programs: Vec<Program>,
}

/// Iterator over the typed batches of storage rows, returned by [`Storage::decode_batches`] and
/// [`Storage::decode_rows`].
pub struct Batches {
    typed: changes::Typed,
    charge: Charge,
}

impl Batches {
    pub(crate) const fn new(typed: changes::Typed, charge: Charge) -> Self {
        Self { typed, charge }
    }

    /// Decodes one batch into its caller's output charge. The caller retains that charge
    /// across any projection sharing the batch's buffers.
    pub fn read(&mut self, output: &mut Charge) -> Result<Option<RecordBatch>, StoreError> {
        self.typed.batch(output)
    }
}

impl fmt::Debug for Batches {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Batches").finish_non_exhaustive()
    }
}

impl Iterator for Batches {
    type Item = Result<RecordBatch, StoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut output = self.charge.split(0);
        match self.read(&mut output) {
            Ok(Some(batch)) => Some(output::export(batch, output)),
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        }
    }
}

impl fmt::Debug for Storage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Storage")
            .field("metadata", &self.metadata())
            .field("sequence", &self.sequence)
            .finish_non_exhaustive()
    }
}

impl Storage {
    /// The schema of the entry `info` declares under the runtime metadata.
    #[cfg(any(test, feature = "testing"))]
    pub fn new(
        runtime: ([u8; IDENTITY_BYTES], Arc<frame_metadata::RuntimeMetadataPrefixed>),
        info: StorageInfo<'_, u32>,
    ) -> Result<Self, StoreError> {
        let (identity, metadata) = runtime;
        let types = schema::Schema::new(metadata, &identity, &[])?;
        Self::prepared(&types, info)
    }

    pub(crate) fn prepared(
        owner: &schema::Schema,
        info: StorageInfo<'_, u32>,
    ) -> Result<Self, StoreError> {
        let schema::SelectedStorage { schema: types, hashers, sequence } =
            owner.clone().storage(&info)?;
        let mut fields = Vec::new();
        // reason: the columns hold one per hasher and then the value, so the hashers bound the loop.
        for (&hasher, column) in hashers.iter().zip(types.columns()) {
            let field = &column.1;
            fields.push(if hasher.ends_with_key() {
                Arc::clone(field)
            } else {
                let length = i32::try_from(hasher.len_excluding_key())
                    .expect("a hasher's digest length fits in i32");
                Arc::new(
                    field
                        .as_ref()
                        .clone()
                        .with_data_type(DataType::FixedSizeBinary(length))
                        .with_nullable(false),
                )
            });
        }
        if sequence.is_some() {
            fields.push(Arc::new(Field::new("index", DataType::UInt32, true)));
        }
        fields.push(Arc::new(Field::new("block", DataType::UInt32, false)));
        fields.push(Arc::new(Field::new("hashed", DataType::Boolean, true)));
        let value = &types
            .columns()
            .get(hashers.len())
            .expect("a storage schema has a value column after its key columns")
            .1;
        fields.push(Arc::new(value.as_ref().clone().with_nullable(true)));
        let fields = Arc::new(arrow::datatypes::Schema::new(fields));
        let programs: Result<Vec<Program>, _> =
            (0..types.columns().len()).map(|column| Program::new(&types, column)).collect();
        let programs = programs?;
        Ok(Self { types, info: info.into_owned(), hashers, sequence, fields, programs })
    }

    pub(crate) fn metadata(&self) -> [u8; IDENTITY_BYTES] {
        self.types.identity()
    }

    /// Maps canonical suffix, block, hashed and value columns through the file mapper.
    pub fn decode_batches(
        self: &Arc<Self>,
        batch: RecordBatch,
        charge: Charge,
    ) -> Result<Batches, StoreError> {
        Self::validate(&batch)?;
        changes::storage_batch(batch, self, None, None, charge)
    }

    /// Owns admitted native rows and decodes bounded typed batches without staging raw Arrow.
    /// Without a row bound, batches use the schema's output capacity.
    pub fn decode_rows(
        self: &Arc<Self>,
        rows: Vec<crate::file::Row>,
        entry: &Entry,
        columns: Option<Arc<[usize]>>,
        value: Option<Arc<Selected>>,
        limit: Option<core::num::NonZeroUsize>,
        charge: Charge,
    ) -> Result<Batches, StoreError> {
        changes::storage_rows(rows, entry, self, columns, value, limit, charge)
    }

    /// The fields a decode of the selected `columns` and value returns; every field when
    /// neither is given.
    pub fn selected_fields(
        &self,
        columns: Option<&[usize]>,
        value: Option<&Selected>,
    ) -> Result<SchemaRef, StoreError> {
        if columns.is_none() && value.is_none() {
            return Ok(self.fields());
        }
        let mut fields = Vec::from(&**self.fields.fields());
        let at = self.fields.index_of("value")?;
        if columns.is_none_or(|columns| columns.contains(&at)) {
            let slot = fields.get_mut(at).expect("index_of names a field of the schema");
            let field = match value {
                Some(value) => Arc::clone(value.field()),
                None => Arc::clone(slot),
            };
            *slot = Arc::new(field.as_ref().clone().with_nullable(true));
        }
        let fields = arrow::datatypes::Schema::new(fields);
        Ok(Arc::new(match columns {
            Some(columns) => fields.project(columns)?,
            None => fields,
        }))
    }

    /// The rows decoding `rows` yields: one per scalar value or sequence element.
    pub fn count_native_rows(&self, rows: &[crate::file::Row]) -> Result<usize, StoreError> {
        changes::count_native_rows(rows, self)
    }

    fn validate(batch: &RecordBatch) -> Result<(), StoreError> {
        if batch.num_columns() != RAW_COLUMNS {
            return Err(StoreError::InvalidColumns);
        }
        let actual = batch.schema();
        let expected = raw("suffix", "value");
        // reason: the batch has four columns by the check above and `raw` declares four fields.
        let types_differ = actual
            .fields()
            .iter()
            .zip(expected.fields())
            .any(|(field, wanted)| field.data_type() != wanted.data_type());
        let nulls = batch.column(0).null_count() != 0 || batch.column(1).null_count() != 0;
        let unpaired = (0..batch.num_rows())
            .any(|row| batch.column(2).is_valid(row) != batch.column(3).is_valid(row));
        if types_differ || nulls || unpaired {
            return Err(StoreError::InvalidColumns);
        }
        Ok(())
    }

    /// Every typed batch `batch` decodes to.
    #[cfg(any(test, feature = "testing"))]
    pub fn decode(
        self: &Arc<Self>,
        batch: RecordBatch,
        charge: Charge,
    ) -> Result<Vec<RecordBatch>, StoreError> {
        self.decode_batches(batch, charge)?.collect()
    }

    /// The typed columns of the entry's keys and value.
    pub fn types(&self) -> &schema::Schema {
        &self.types
    }

    /// The declaration the schema was built from, as frame-decode reads keys with it.
    pub(crate) fn info(&self) -> &StorageInfo<'static, u32> {
        &self.info
    }

    /// The programs of the key parts, in key order.
    pub fn keys(&self) -> &[Program] {
        self.programs
            .get(..self.hashers.len())
            .expect("a storage schema has one program per key part")
    }

    /// The whole value's program.
    pub fn value(&self) -> &Program {
        self.programs
            .get(self.hashers.len())
            .expect("a storage schema has a value program after its key parts")
    }

    /// The value's program for `paths`.
    pub fn selected(&self, paths: &[Vec<usize>]) -> Result<Program, StoreError> {
        Ok(Program::selected(&self.types, self.hashers.len(), paths)?)
    }

    /// The key hashers, in key order.
    pub fn hashers(&self) -> &[StorageHasher] {
        &self.hashers
    }

    pub(crate) fn sequence(&self) -> Option<usize> {
        self.sequence
    }

    /// Whether rows of both schemas decode to the same columns.
    pub fn compatible(&self, other: &Self) -> bool {
        self.sequence == other.sequence
            && self.hashers == other.hashers
            && self.types.compatible(&other.types)
    }

    /// Every field a decode returns.
    pub fn fields(&self) -> SchemaRef {
        Arc::clone(&self.fields)
    }
}

/// The fields of a body file: typed by `table`, or raw canonical bytes.
pub(crate) fn bodies(table: Option<&shukuzo_core::extrinsic::table::Table>) -> SchemaRef {
    match table {
        Some(table) => extrinsics(table.field()),
        None => extrinsics(&Field::new("value", DataType::Binary, true)),
    }
}

/// The fields of a body file whose value column is `value`.
pub fn extrinsics(value: &Field) -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new("index", DataType::UInt32, true),
        Field::new("block", DataType::UInt32, false),
        Field::new("hashed", DataType::Boolean, true),
        value.clone().with_nullable(true),
    ]))
}

#[cfg(test)]
mod tests;
