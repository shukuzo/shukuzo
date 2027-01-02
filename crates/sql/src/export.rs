//! Writing a query result as a Parquet, JSON or CSV file.

use core::fmt;
use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayAccessor, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray,
    LargeBinaryArray, PrimitiveArray, StringBuilder,
};
use arrow::compute;
use arrow::datatypes::{
    self, ArrowTemporalType, DataType, DurationMillisecondType, DurationSecondType, Field,
    FieldRef, Fields, Float16Type, Float32Type, Float64Type, IntervalUnit, Schema, SchemaRef,
    TimeUnit,
};
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchWriter};
use arrow::util::display::{
    ArrayFormatter, ArrayFormatterFactory, DisplayIndex, FormatOptions, FormatResult,
};
use arrow_json::writer::{self, Encoder, EncoderFactory, EncoderOptions, NullableEncoder};
use datafusion::common::DataFusionError;
use datafusion::functions::utils;
use datafusion::logical_expr::expr_fn::SimpleScalarUDF;
use datafusion::logical_expr::{ScalarUDF, Signature, Volatility};
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use shukuzo_core::scale;
use shukuzo_kernel::limits::Depth;

use crate::error;
use crate::session::exported;

/// The file format of an exported result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// Apache Parquet.
    Parquet,
    /// A JSON array with one object per row and explicit nulls.
    Json,
    /// Comma-separated values with a header row.
    Csv,
}

/// The encoded size at which an exported Parquet row group is written, the format's usual target;
/// a row group is buffered outside the query pool until it is written.
const EXPORT_ROW_GROUP_BYTES: usize = 128 << 20;
const ZSTD_LEVEL: i32 = 3;

/// The largest decimal precision that Parquet accepts as a dictionary value.
const DICTIONARY_DECIMAL_PRECISION: u8 = 18;

/// The size at which a text export writes the rows it has buffered.
const BUFFER_BYTES: usize = 8 << 10;

/// The text of a NULL value, in a table cell and inside a nested value's text. A CSV field
/// leaves a NULL empty and JSON writes null.
pub const NULL: &str = "NULL";

/// The one text of each value: Arrow's display, with NULL printed and every binary kind as `0x`
/// and lowercase hex at any depth.
const OPTIONS: FormatOptions<'static> = FormatOptions::new()
    .with_null(NULL)
    .with_display_error(false)
    .with_formatter_factory(Some(&Hex));

/// Schema validation precedes native writer construction. Every batch must keep
/// that exact schema.
///
pub struct Writer<W: Write + Send> {
    schema: SchemaRef,
    kind: Kind<W>,
}

impl<W: Write + Send> fmt::Debug for Writer<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Writer").field("schema", &self.schema).finish_non_exhaustive()
    }
}

enum Kind<W: Write + Send> {
    Parquet(Box<ArrowWriter<W>>),
    Json(Json<W>),
    Csv(Csv<W>),
}

impl<W: Write + Send> Writer<W> {
    /// A writer of rows of `schema` into `file`; Parquet and CSV refuse a schema with no column.
    pub fn try_new(mut file: W, schema: SchemaRef, format: Format) -> Result<Self, ArrowError> {
        if schema.fields().is_empty() && format != Format::Json {
            return Err(ArrowError::SchemaError(String::from(
                "Parquet and CSV exports require at least one selected column",
            )));
        }
        let kind = match format {
            Format::Parquet => {
                if let Some(name) = duplicate_name(schema.fields()) {
                    return Err(ArrowError::SchemaError(format!(
                        "duplicate export field {name:?} at row"
                    )));
                }
                for field in schema.fields() {
                    parquet(field.data_type(), field.name(), PARQUET)?;
                }
                let properties = WriterProperties::builder()
                    .set_max_row_group_bytes(Some(EXPORT_ROW_GROUP_BYTES))
                    .set_compression(Compression::ZSTD(ZstdLevel::try_new(ZSTD_LEVEL)?))
                    .build();
                Kind::Parquet(Box::new(ArrowWriter::try_new(
                    file,
                    Arc::clone(&schema),
                    Some(properties),
                )?))
            }
            Format::Json => {
                if let Some(name) = duplicate_name(schema.fields()) {
                    return Err(ArrowError::SchemaError(format!(
                        "JSON has duplicate object key {name:?} at row"
                    )));
                }
                let text = Text::try_new(&schema)?;
                Kind::Json(Json {
                    output: file,
                    text,
                    keys: keys(schema.fields())?,
                    started: false,
                })
            }
            Format::Csv => {
                let text = Text::try_new(&schema)?;
                file.write_all(header(schema.fields()).as_bytes())?;
                Kind::Csv(Csv { output: file, text })
            }
        };
        Ok(Self { schema, kind })
    }
}

impl<W: Write + Send> RecordBatchWriter for Writer<W> {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), ArrowError> {
        // reason: a session's batches share its reader's schema, so only another schema is
        // compared field by field.
        if !Arc::ptr_eq(batch.schema_ref(), &self.schema) && **batch.schema_ref() != *self.schema {
            return Err(ArrowError::SchemaError(String::from(
                "export batch schema differs from the query schema",
            )));
        }
        match &mut self.kind {
            Kind::Parquet(writer) => Ok(writer.write(batch)?),
            Kind::Json(writer) => writer.write(self.schema.fields(), batch),
            Kind::Csv(writer) => writer.write(batch),
        }
    }

    fn close(self) -> Result<(), ArrowError> {
        match self.kind {
            Kind::Parquet(writer) => RecordBatchWriter::close(*writer),
            Kind::Json(writer) => writer.close(),
            Kind::Csv(mut writer) => Ok(writer.output.flush()?),
        }
    }
}

/// The text of a result's values, which the table, CSV and JSON print: each column is read in its
/// plain type.
#[derive(Debug)]
pub struct Text {
    /// Each column's type with every dictionary and run-end encoding replaced by its values' type.
    kinds: Vec<DataType>,
}

/// Maximum schema nesting depth accepted when formatting remote query results.
const SCHEMA_DEPTH: Depth = Depth(2048);

impl Text {
    /// The text of the columns of `schema`.
    pub fn try_new(schema: &Schema) -> Result<Self, ArrowError> {
        let fields = schema.fields().iter();
        let kinds = fields.map(|field| printed(field).map(|plain| plain.data_type().clone()));
        Ok(Self { kinds: kinds.collect::<Result<_, ArrowError>>()? })
    }

    /// The text of a plain column. Only nested strings need quotes inside the value.
    pub fn formatter(array: &dyn Array) -> Result<ArrayFormatter<'_>, ArrowError> {
        let options = OPTIONS.with_quoted_strings(array.data_type().is_nested());
        match Hex.create_array_formatter(array, &options, None)? {
            Some(formatter) => Ok(formatter),
            None => ArrayFormatter::try_new(array, &options),
        }
    }

    /// The columns of `batch` in their plain types, so that no text sees a dictionary.
    pub fn columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, ArrowError> {
        // reason: a batch holds one column for each field of its schema.
        batch
            .columns()
            .iter()
            .zip(&self.kinds)
            .map(|(array, kind)| compute::cast(array.as_ref(), kind))
            .collect()
    }
}

/// Formats one row of `array` in the table's text form.
pub(crate) fn value_text(array: &dyn Array, row: usize) -> Result<String, ArrowError> {
    Text::formatter(array)?.value(row).try_to_string()
}

/// `field` in its plain type.
fn printed(field: &FieldRef) -> Result<FieldRef, ArrowError> {
    let Some(plain) = plain_field(field, SCHEMA_DEPTH) else {
        return Err(ArrowError::SchemaError(format!(
            "the column {} is too deeply nested or has an unsupported type for text output",
            field.name()
        )));
    };
    Ok(plain)
}

/// `kind` with every dictionary and run-end encoding replaced by its values' type, at any depth,
/// or None for a view or a type beyond the nesting budget.
fn plain(kind: &DataType, depth: Depth) -> Option<DataType> {
    let below = depth.descend()?;
    Some(match kind {
        DataType::Utf8View | DataType::BinaryView => return None,
        DataType::Dictionary(_, values) => plain(values, below)?,
        DataType::RunEndEncoded(_, values) => plain(values.data_type(), below)?,
        DataType::Struct(fields) => DataType::Struct(
            fields.iter().map(|field| plain_field(field, below)).collect::<Option<_>>()?,
        ),
        DataType::List(item) => DataType::List(plain_field(item, below)?),
        DataType::LargeList(item) => DataType::LargeList(plain_field(item, below)?),
        DataType::ListView(item) => DataType::ListView(plain_field(item, below)?),
        DataType::LargeListView(item) => DataType::LargeListView(plain_field(item, below)?),
        DataType::FixedSizeList(item, size) => {
            DataType::FixedSizeList(plain_field(item, below)?, *size)
        }
        DataType::Map(entries, sorted) => DataType::Map(plain_field(entries, below)?, *sorted),
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Union(_, _)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _) => kind.clone(),
    })
}

fn plain_field(field: &FieldRef, depth: Depth) -> Option<FieldRef> {
    Some(Arc::new(field.as_ref().clone().with_data_type(plain(field.data_type(), depth)?)))
}

/// Writes every binary kind as `0x` and lowercase hex, in a value's text and as a JSON string, and
/// refuses a nonfinite number, which JSON cannot write, at any depth.
#[derive(Debug)]
struct Hex;

impl ArrayFormatterFactory for Hex {
    fn create_array_formatter<'array>(
        &self,
        array: &'array dyn Array,
        options: &FormatOptions<'array>,
        _field: Option<&'array Field>,
    ) -> Result<Option<ArrayFormatter<'array>>, ArrowError> {
        if let Some(value) = invalid_time(array) {
            return Err(ArrowError::CastError(format!("cannot print {value} as a time")));
        }
        let safe = options.safe();
        Ok(Bytes::of(array).map(|bytes| ArrayFormatter::new(Box::new(bytes), safe)))
    }
}

impl EncoderFactory for Hex {
    fn make_default_encoder<'array>(
        &self,
        field: &'array FieldRef,
        array: &'array dyn Array,
        _options: &'array EncoderOptions,
    ) -> Result<Option<NullableEncoder<'array>>, ArrowError> {
        if let Some(value) = invalid_time(array) {
            return Err(ArrowError::InvalidArgumentError(format!(
                "JSON cannot print {value} as a time in {}",
                field.name()
            )));
        }
        if nonfinite(array) {
            return Err(ArrowError::InvalidArgumentError(format!(
                "JSON cannot write nonfinite numbers at {}",
                field.name()
            )));
        }
        let nulls = array.nulls();
        Ok(Bytes::of(array).map(|bytes| NullableEncoder::new(Box::new(bytes), nulls.cloned())))
    }
}

/// The first value Arrow would print as an error or an invalid duration.
fn invalid_time(array: &dyn Array) -> Option<i64> {
    arrow::array::downcast_temporal_array!(
        array => out_of_range(array),
        DataType::Duration(TimeUnit::Second) => {
            out_of_range(array.as_primitive::<DurationSecondType>())
        }
        DataType::Duration(TimeUnit::Millisecond) => {
            out_of_range(array.as_primitive::<DurationMillisecondType>())
        }
        _ => None
    )
}

fn out_of_range<T: ArrowTemporalType>(array: &PrimitiveArray<T>) -> Option<i64>
where
    i64: From<T::Native>,
{
    for row in 0..array.len() {
        if array.is_null(row) {
            continue;
        }
        let invalid = if matches!(T::DATA_TYPE, DataType::Time32(_) | DataType::Time64(_)) {
            array.value_as_time(row).is_none()
        } else if matches!(T::DATA_TYPE, DataType::Duration(_)) {
            array.value_as_duration(row).is_none()
        } else {
            array.value_as_datetime(row).is_none()
        };
        if invalid {
            return Some(i64::from(array.value(row)));
        }
    }
    None
}

/// Whether `array` holds floating-point numbers and one of them is nonfinite.
fn nonfinite(array: &dyn Array) -> bool {
    if let Some(values) = array.as_primitive_opt::<Float64Type>() {
        values.iter().flatten().any(|value| !value.is_finite())
    } else if let Some(values) = array.as_primitive_opt::<Float32Type>() {
        values.iter().flatten().any(|value| !value.is_finite())
    } else {
        array
            .as_primitive_opt::<Float16Type>()
            .is_some_and(|values| values.iter().flatten().any(|value| !value.is_finite()))
    }
}

/// A column of one of Arrow's binary kinds.
#[derive(Clone, Copy)]
enum Bytes<'array> {
    Binary(&'array BinaryArray),
    LargeBinary(&'array LargeBinaryArray),
    FixedSizeBinary(&'array FixedSizeBinaryArray),
}

impl<'array> Bytes<'array> {
    fn of(array: &'array dyn Array) -> Option<Self> {
        if let Some(values) = array.as_binary_opt::<i32>() {
            Some(Self::Binary(values))
        } else if let Some(values) = array.as_binary_opt::<i64>() {
            Some(Self::LargeBinary(values))
        } else {
            array.as_fixed_size_binary_opt().map(Self::FixedSizeBinary)
        }
    }

    /// The value at `row`, or None when it is null.
    fn value(self, row: usize) -> Option<&'array [u8]> {
        match self {
            Self::Binary(values) => valid(values, row),
            Self::LargeBinary(values) => valid(values, row),
            Self::FixedSizeBinary(values) => valid(values, row),
        }
    }
}

fn valid<'array, A: ArrayAccessor<Item = &'array [u8]> + Copy>(
    values: A,
    row: usize,
) -> Option<&'array [u8]> {
    if values.is_valid(row) { Some(values.value(row)) } else { None }
}

/// The bytes encoded at a time; a fixed chunk lets the compiler unroll the encoding, and a hash or an
/// account is one chunk.
const CHUNK_BYTES: usize = 32;

impl DisplayIndex for Bytes<'_> {
    fn write(&self, idx: usize, f: &mut dyn fmt::Write) -> FormatResult {
        match self.value(idx) {
            Some(value) => {
                f.write_str("0x")?;
                hex(value, |digits| {
                    let Ok(text) = core::str::from_utf8(digits) else { return Err(fmt::Error) };
                    f.write_str(text)
                })?;
            }
            None => f.write_str(NULL)?,
        }
        Ok(())
    }
}

impl Encoder for Bytes<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        match self.value(idx) {
            Some(value) => {
                out.extend_from_slice(b"\"0x");
                let Ok(()) = hex::<core::convert::Infallible, _>(value, |digits| {
                    out.extend_from_slice(digits);
                    Ok(())
                });
                out.push(b'"');
            }
            None => out.extend_from_slice(b"null"),
        }
    }
}

/// Passes the lowercase hex digits of `bytes`, two a byte, to `write` a chunk at a time.
fn hex<E, F: FnMut(&[u8]) -> Result<(), E>>(bytes: &[u8], mut write: F) -> Result<(), E> {
    let (chunks, remainder) = bytes.as_chunks::<CHUNK_BYTES>();
    let mut digits = [0; 2 * CHUNK_BYTES];
    for chunk in chunks {
        hex::encode_to_slice(chunk, &mut digits).expect("two hex digits per byte");
        write(&digits)?;
    }
    let (digits, _) = digits
        .split_at_mut_checked(2 * remainder.len())
        .expect("a remainder is shorter than a chunk");
    hex::encode_to_slice(remainder, digits).expect("two hex digits per byte");
    write(digits)
}

/// A JSON array of one object for each row, written as the batches arrive.
struct Json<W> {
    output: W,
    text: Text,
    /// Each column's object key and its separator from the previous one.
    keys: Vec<Vec<u8>>,
    /// Whether a row was written, which opened the array.
    started: bool,
}

/// How JSON writes a value: NULL inside it is written, and `Hex` names every byte string.
fn json_options() -> EncoderOptions {
    EncoderOptions::default().with_explicit_nulls(true).with_encoder_factory(Arc::new(Hex))
}

/// `to_json(value)`: the text that a JSON export writes for the value, or NULL for a NULL.
pub(crate) fn to_json() -> ScalarUDF {
    ScalarUDF::from(SimpleScalarUDF::new_with_signature(
        "to_json",
        Signature::any(1, Volatility::Immutable),
        DataType::Utf8,
        Arc::new(utils::make_scalar_function(json, Vec::new())),
    ))
}

fn json(arguments: &[ArrayRef]) -> Result<ArrayRef, DataFusionError> {
    let [array] = arguments else { return Err(error::defect("to_json takes one argument")) };
    let kind = exported::offset_type(array.data_type());
    let field = printed(&Arc::new(Field::new("to_json", kind, true)))?;
    let values = compute::cast(array, field.data_type())?;
    let options = json_options();
    let mut encoder = writer::make_encoder(&field, &values, &options)?;
    let mut output = StringBuilder::new();
    let mut buffer = Vec::new();
    for row in 0..values.len() {
        if encoder.is_null(row) {
            output.append_null();
        } else {
            encoder.encode(row, &mut buffer);
            output.append_value(core::str::from_utf8(&buffer).map_err(ArrowError::from)?);
            buffer.clear();
        }
    }
    Ok(Arc::new(output.finish()))
}

impl<W: Write> Json<W> {
    fn write(&mut self, fields: &Fields, batch: &RecordBatch) -> Result<(), ArrowError> {
        let columns = self.text.columns(batch)?;
        let options = json_options();
        let mut encoders = Vec::with_capacity(columns.len());
        // reason: a batch holds one column for each field of its schema.
        for (field, array) in fields.iter().zip(&columns) {
            encoders.push(writer::make_encoder(field, array.as_ref(), &options)?);
        }
        let mut buffer = Vec::with_capacity(BUFFER_BYTES);
        for row in 0..batch.num_rows() {
            buffer.push(if self.started { b',' } else { b'[' });
            self.started = true;
            buffer.push(b'{');
            // reason: the keys were made from the schema that every batch keeps.
            for (key, encoder) in self.keys.iter().zip(&mut encoders) {
                buffer.extend_from_slice(key);
                if encoder.is_null(row) {
                    buffer.extend_from_slice(b"null");
                } else {
                    encoder.encode(row, &mut buffer);
                }
            }
            buffer.push(b'}');
            if buffer.len() > BUFFER_BYTES {
                self.output.write_all(&buffer)?;
                buffer.clear();
            }
        }
        Ok(self.output.write_all(&buffer)?)
    }

    fn close(mut self) -> Result<(), ArrowError> {
        if !self.started {
            self.output.write_all(b"[")?;
        }
        self.output.write_all(b"]")?;
        Ok(self.output.flush()?)
    }
}

/// Each column's JSON object key, after a comma for every column but the first.
fn keys(fields: &Fields) -> Result<Vec<Vec<u8>>, ArrowError> {
    let mut keys = Vec::with_capacity(fields.len());
    for field in fields {
        let mut key = Vec::new();
        if !keys.is_empty() {
            key.push(b',');
        }
        serde_json::to_writer(&mut key, field.name())
            .map_err(|error| ArrowError::JsonError(format!("{error}")))?;
        key.push(b':');
        keys.push(key);
    }
    Ok(keys)
}

/// Comma-separated values written as the batches arrive. A NULL is an empty field; any other
/// value is its text, quoted unless the column is numeric or Boolean.
struct Csv<W> {
    output: W,
    text: Text,
}

impl<W: Write> Csv<W> {
    fn write(&mut self, batch: &RecordBatch) -> Result<(), ArrowError> {
        let columns = self.text.columns(batch)?;
        let mut cells = Vec::with_capacity(columns.len());
        for array in &columns {
            let kind = array.data_type();
            let quoted = !(kind.is_numeric() || kind == &DataType::Boolean);
            cells.push((Text::formatter(array.as_ref())?, array.logical_nulls(), quoted));
        }
        let mut buffer = String::with_capacity(BUFFER_BYTES);
        for row in 0..batch.num_rows() {
            for (index, (formatter, nulls, quoted)) in cells.iter().enumerate() {
                if index != 0 {
                    buffer.push(',');
                }
                if nulls.as_ref().is_some_and(|nulls| nulls.is_null(row)) {
                    continue;
                }
                if *quoted {
                    buffer.push('"');
                    formatter.value(row).write(&mut Quoted(&mut buffer))?;
                    buffer.push('"');
                } else {
                    formatter.value(row).write(&mut buffer)?;
                }
            }
            buffer.push('\n');
            if buffer.len() > BUFFER_BYTES {
                self.output.write_all(buffer.as_bytes())?;
                buffer.clear();
            }
        }
        Ok(self.output.write_all(buffer.as_bytes())?)
    }
}

/// The CSV header: each column's name, quoted.
fn header(fields: &Fields) -> String {
    let mut header = String::new();
    for field in fields {
        if !header.is_empty() {
            header.push(',');
        }
        header.push('"');
        escape(&mut header, field.name());
        header.push('"');
    }
    header.push('\n');
    header
}

/// The text of a quoted CSV field as it is written.
struct Quoted<'buffer>(&'buffer mut String);

impl fmt::Write for Quoted<'_> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        escape(self.0, s);
        Ok(())
    }
}

/// Appends `text` to a quoted CSV field, doubling each quote.
fn escape(field: &mut String, text: &str) {
    for (index, part) in text.split('"').enumerate() {
        if index != 0 {
            field.push_str("\"\"");
        }
        field.push_str(part);
    }
}

const PARQUET: Depth = Depth(scale::MAX_DEPTH);

fn parquet(kind: &DataType, path: &str, depth: Depth) -> Result<(), ArrowError> {
    let Some(below) = depth.descend() else {
        return Err(ArrowError::MemoryError(format!(
            "export exceeds the accepted nesting depth of {} at {path}",
            scale::MAX_DEPTH
        )));
    };
    match kind {
        DataType::Utf8View
        | DataType::BinaryView
        | DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _)
        | DataType::Time32(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        | DataType::Time64(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Interval(IntervalUnit::MonthDayNano) => reject(path, kind),
        DataType::FixedSizeBinary(width) if *width <= 0 => reject(path, kind),
        DataType::Decimal32(precision, scale) => {
            decimal(path, kind, *precision, *scale, datatypes::DECIMAL32_MAX_PRECISION)
        }
        DataType::Decimal64(precision, scale) => {
            decimal(path, kind, *precision, *scale, datatypes::DECIMAL64_MAX_PRECISION)
        }
        DataType::Decimal128(precision, scale) => {
            decimal(path, kind, *precision, *scale, datatypes::DECIMAL128_MAX_PRECISION)
        }
        DataType::Decimal256(precision, scale) => {
            decimal(path, kind, *precision, *scale, datatypes::DECIMAL256_MAX_PRECISION)
        }
        DataType::Struct(fields) => members(fields, kind, path, below),
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::ListView(child)
        | DataType::LargeListView(child) => parquet(child.data_type(), &format!("{path}[]"), below),
        DataType::Map(entries, _) => parquet(entries.data_type(), path, below),
        DataType::Dictionary(_, value) => dictionary(kind, value, path, below),
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float16
        | DataType::Float32
        | DataType::Float64
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Time64(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        | DataType::Duration(_)
        | DataType::Interval(IntervalUnit::YearMonth | IntervalUnit::DayTime)
        | DataType::Binary
        | DataType::FixedSizeBinary(_)
        | DataType::LargeBinary
        | DataType::Utf8
        | DataType::LargeUtf8 => Ok(()),
    }
}

fn members(fields: &Fields, kind: &DataType, path: &str, depth: Depth) -> Result<(), ArrowError> {
    if fields.is_empty() {
        return reject(path, kind);
    }
    if let Some(name) = duplicate_name(fields) {
        return Err(ArrowError::SchemaError(format!("duplicate export field {name:?} at {path}")));
    }
    for child in fields {
        parquet(child.data_type(), &format!("{path}.{}", child.name()), depth)?;
    }
    Ok(())
}

fn duplicate_name(fields: &Fields) -> Option<&str> {
    let mut names = BTreeSet::new();
    for field in fields {
        if !names.insert(field.name()) {
            return Some(field.name());
        }
    }
    None
}

fn dictionary(
    kind: &DataType,
    value: &DataType,
    path: &str,
    depth: Depth,
) -> Result<(), ArrowError> {
    parquet(value, path, depth)?;
    match value {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::FixedSizeBinary(_)
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64
        | DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _) => Ok(()),
        DataType::Decimal128(precision, _) | DataType::Decimal256(precision, _)
            if *precision <= DICTIONARY_DECIMAL_PRECISION =>
        {
            Ok(())
        }
        DataType::Null
        | DataType::Boolean
        | DataType::Float16
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Interval(_)
        | DataType::BinaryView
        | DataType::Utf8View
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Map(_, _)
        | DataType::RunEndEncoded(_, _) => reject(path, kind),
    }
}

fn reject(path: &str, kind: &DataType) -> Result<(), ArrowError> {
    Err(ArrowError::SchemaError(format!("unsupported export field {path}: {kind}")))
}

/// Accepts a decimal of `precision` and `scale` whose precision is at most `maximum`.
fn decimal(
    path: &str,
    kind: &DataType,
    precision: u8,
    scale: i8,
    maximum: u8,
) -> Result<(), ArrowError> {
    if !(1..=maximum).contains(&precision) || scale < 0 || scale.cast_unsigned() > precision {
        reject(path, kind)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
