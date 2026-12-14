use crate::session::Depth;
use crate::status::SS58_FORMAT;
use arrow::array::{
    Array, ArrayAccessor, ArrayRef, AsArray as _, BinaryArray, BinaryViewArray,
    FixedSizeBinaryArray, LargeBinaryArray,
};
use arrow::compute::cast;
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION, DataType, Field, FieldRef, Fields, Float16Type, Float32Type,
    Float64Type, IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchWriter};
use arrow::util::display::{
    ArrayFormatter, ArrayFormatterFactory, DisplayIndex, FormatOptions, FormatResult,
};
use arrow_json::writer::{Encoder, EncoderFactory, EncoderOptions, NullableEncoder, make_encoder};
use core::fmt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use shukuzo_core::{scale, schema, ss58};
use std::collections::BTreeSet;
use std::io::Write;
use std::sync::Arc;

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
const OPTIONS: FormatOptions<'static> =
    FormatOptions::new().with_null(NULL).with_formatter_factory(Some(&Hex));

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
    pub fn new(mut file: W, schema: SchemaRef, format: Format) -> Result<Self, ArrowError> {
        if schema.fields().is_empty() && format != Format::Json {
            return Err(ArrowError::SchemaError(String::from(
                "Parquet and CSV exports require at least one selected column",
            )));
        }
        let kind = match format {
            Format::Parquet => {
                if let Some(name) = duplicate_name(schema.fields()) {
                    return Err(ArrowError::SchemaError(format!(
                        "duplicate export field {name:?} at row; use unique field names"
                    )));
                }
                for field in schema.fields() {
                    parquet(field.data_type(), field.name(), Depth::new(scale::MAX_DEPTH))?;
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
                        "JSON has duplicate object key {name:?} at row; use unique field names"
                    )));
                }
                let text = Text::new(&schema)?;
                Kind::Json(Json {
                    output: file,
                    text,
                    keys: keys(schema.fields())?,
                    started: false,
                })
            }
            Format::Csv => {
                let text = Text::new(&schema)?;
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
            Kind::Csv(writer) => writer.write(self.schema.fields(), batch),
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
/// plain type, and a top-level account column is written in SS58.
#[derive(Debug)]
pub struct Text {
    /// Each column's type with every dictionary and run-end encoding replaced by its values' type.
    kinds: Vec<DataType>,
    /// The chain's SS58 format, which a result schema with an account column carries.
    format: Option<u16>,
}

impl Text {
    /// The text of the columns of `schema`.
    pub fn new(schema: &Schema) -> Result<Self, ArrowError> {
        let format = match schema.metadata().get(SS58_FORMAT) {
            Some(number) => match number.parse::<u16>() {
                Ok(format) => Some(format),
                Err(error) => {
                    return Err(ArrowError::SchemaError(format!(
                        "the result's SS58 format {number:?} is not a 16-bit number: {error}"
                    )));
                }
            },
            None => None,
        };
        let mut kinds = Vec::with_capacity(schema.fields().len());
        for field in schema.fields() {
            let Some(kind) = plain(field.data_type(), Depth::ROOT) else {
                return Err(ArrowError::SchemaError(format!(
                    "the column {} nests too deeply to print; select the fields below it",
                    field.name()
                )));
            };
            kinds.push(kind);
        }
        Ok(Self { kinds, format })
    }

    /// The columns of `batch` in their plain types, so that no text sees a dictionary.
    pub fn columns(&self, batch: &RecordBatch) -> Result<Vec<ArrayRef>, ArrowError> {
        // reason: a batch holds one column for each field of its schema.
        batch
            .columns()
            .iter()
            .zip(&self.kinds)
            .map(|(array, kind)| cast(array.as_ref(), kind))
            .collect()
    }

    /// The text of each value of the top-level column `array`, read by [`Self::columns`], under
    /// `field`.
    pub fn formatter<'array>(
        &self,
        array: &'array dyn Array,
        field: &Field,
    ) -> Result<ArrayFormatter<'array>, ArrowError> {
        let display: Box<dyn DisplayIndex + 'array> =
            if let Some(address) = self.address(array, field)? {
                Box::new(address)
            } else if let Some(bytes) = Bytes::of(array) {
                Box::new(bytes)
            } else {
                return ArrayFormatter::try_new(array, &OPTIONS);
            };
        Ok(ArrayFormatter::new(display, OPTIONS.safe()))
    }

    /// The SS58 text of the top-level column `array` when `field` is an account.
    fn address<'array>(
        &self,
        array: &'array dyn Array,
        field: &Field,
    ) -> Result<Option<Address<'array>>, ArrowError> {
        if field.data_type() != &DataType::FixedSizeBinary(32)
            || !field.metadata().contains_key(schema::ACCOUNT)
        {
            return Ok(None);
        }
        let Some(format) = self.format else {
            return Err(ArrowError::SchemaError(String::from(
                "account display requires properties.ss58Format in the chain specification",
            )));
        };
        let Some(format) = ss58::Format::bind(format) else {
            return Err(ArrowError::SchemaError(format!("invalid SS58 format {format}")));
        };
        Ok(Some(Address { values: array.as_fixed_size_binary(), format }))
    }
}

/// `kind` with every dictionary and run-end encoding replaced by its values' type, at any depth,
/// or None when it nests deeper than `depth`, the budget Flight carries a result's fields with.
fn plain(kind: &DataType, depth: Depth) -> Option<DataType> {
    let below = depth.descend()?;
    Some(match kind {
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
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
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
        if nonfinite(array) {
            return Err(ArrowError::InvalidArgumentError(format!(
                "JSON requires CAST(expr AS VARCHAR) for nonfinite numbers at {}",
                field.name()
            )));
        }
        let nulls = array.nulls();
        Ok(Bytes::of(array).map(|bytes| NullableEncoder::new(Box::new(bytes), nulls.cloned())))
    }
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
    BinaryView(&'array BinaryViewArray),
    FixedSizeBinary(&'array FixedSizeBinaryArray),
}

impl<'array> Bytes<'array> {
    fn of(array: &'array dyn Array) -> Option<Self> {
        if let Some(values) = array.as_binary_opt::<i32>() {
            Some(Self::Binary(values))
        } else if let Some(values) = array.as_binary_opt::<i64>() {
            Some(Self::LargeBinary(values))
        } else if let Some(values) = array.as_binary_view_opt() {
            Some(Self::BinaryView(values))
        } else {
            array.as_fixed_size_binary_opt().map(Self::FixedSizeBinary)
        }
    }

    /// The value at `row`, or None when it is null.
    fn value(self, row: usize) -> Option<&'array [u8]> {
        match self {
            Self::Binary(values) => valid(values, row),
            Self::LargeBinary(values) => valid(values, row),
            Self::BinaryView(values) => valid(values, row),
            Self::FixedSizeBinary(values) => valid(values, row),
        }
    }
}

fn valid<'array>(
    values: impl ArrayAccessor<Item = &'array [u8]> + Copy,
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
                let Ok(()) = hex(value, |digits| -> Result<(), core::convert::Infallible> {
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
fn hex<E>(bytes: &[u8], mut write: impl FnMut(&[u8]) -> Result<(), E>) -> Result<(), E> {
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

/// A top-level account column, written in SS58 in the chain's format.
#[derive(Clone, Copy)]
struct Address<'array> {
    values: &'array FixedSizeBinaryArray,
    format: ss58::Format,
}

impl Address<'_> {
    /// The SS58 text of the value at `row`, or None when it is null.
    fn text(self, row: usize, output: &mut [u8; ss58::MAX_TEXT]) -> Option<&str> {
        let bytes = valid(self.values, row)?;
        let account = <&[u8; ss58::ACCOUNT_BYTES]>::try_from(bytes)
            .expect("an account column holds 32-byte values");
        Some(self.format.encode(account, output))
    }
}

impl DisplayIndex for Address<'_> {
    fn write(&self, idx: usize, f: &mut dyn fmt::Write) -> FormatResult {
        match self.text(idx, &mut [0; ss58::MAX_TEXT]) {
            Some(text) => f.write_str(text)?,
            None => f.write_str(NULL)?,
        }
        Ok(())
    }
}

impl Encoder for Address<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        match self.text(idx, &mut [0; ss58::MAX_TEXT]) {
            Some(text) => {
                out.push(b'"');
                out.extend_from_slice(text.as_bytes());
                out.push(b'"');
            }
            None => out.extend_from_slice(b"null"),
        }
    }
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

impl<W: Write> Json<W> {
    fn write(&mut self, fields: &Fields, batch: &RecordBatch) -> Result<(), ArrowError> {
        let columns = self.text.columns(batch)?;
        let options =
            EncoderOptions::default().with_explicit_nulls(true).with_encoder_factory(Arc::new(Hex));
        let mut encoders = Vec::with_capacity(columns.len());
        // reason: a batch holds one column for each field of its schema.
        for (field, array) in fields.iter().zip(&columns) {
            encoders.push(match self.text.address(array.as_ref(), field)? {
                Some(address) => NullableEncoder::new(Box::new(address), array.nulls().cloned()),
                None => make_encoder(field, array.as_ref(), &options)?,
            });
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
    fn write(&mut self, fields: &Fields, batch: &RecordBatch) -> Result<(), ArrowError> {
        let columns = self.text.columns(batch)?;
        let mut cells = Vec::with_capacity(columns.len());
        // reason: a batch holds one column for each field of its schema.
        for (field, array) in fields.iter().zip(&columns) {
            let kind = array.data_type();
            let quoted = !(kind.is_numeric() || kind == &DataType::Boolean);
            cells.push((
                self.text.formatter(array.as_ref(), field)?,
                array.logical_nulls(),
                quoted,
            ));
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

fn parquet(kind: &DataType, path: &str, depth: Depth) -> Result<(), ArrowError> {
    let Some(below) = depth.descend() else {
        return Err(ArrowError::MemoryError(format!(
            "export exceeds the accepted nesting depth of {} at {path}",
            scale::MAX_DEPTH
        )));
    };
    match kind {
        DataType::Union(_, _) => {
            reject(path, kind, "union_tag(expr) and union_extract(expr, 'variant')")
        }
        DataType::RunEndEncoded(_, _) => reject(path, kind, "CAST(expr AS its logical value type)"),
        DataType::Time32(TimeUnit::Microsecond | TimeUnit::Nanosecond)
        | DataType::Time64(TimeUnit::Second | TimeUnit::Millisecond)
        | DataType::Interval(IntervalUnit::MonthDayNano) => {
            reject(path, kind, "CAST(expr AS VARCHAR)")
        }
        DataType::FixedSizeBinary(width) if *width <= 0 => {
            reject(path, kind, "decode(encode(expr, 'hex'), 'hex')")
        }
        DataType::Decimal32(precision, scale) => {
            decimal(path, kind, *precision, *scale, DECIMAL32_MAX_PRECISION)
        }
        DataType::Decimal64(precision, scale) => {
            decimal(path, kind, *precision, *scale, DECIMAL64_MAX_PRECISION)
        }
        DataType::Decimal128(precision, scale) => {
            decimal(path, kind, *precision, *scale, DECIMAL128_MAX_PRECISION)
        }
        DataType::Decimal256(precision, scale) => {
            decimal(path, kind, *precision, *scale, DECIMAL256_MAX_PRECISION)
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
        | DataType::BinaryView
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View => Ok(()),
    }
}

fn members(fields: &Fields, kind: &DataType, path: &str, depth: Depth) -> Result<(), ArrowError> {
    if fields.is_empty() {
        return reject(path, kind, "select a supported scalar field");
    }
    if let Some(name) = duplicate_name(fields) {
        return Err(ArrowError::SchemaError(format!(
            "duplicate export field {name:?} at {path}; use unique field names"
        )));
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
        | DataType::RunEndEncoded(_, _) => {
            reject(path, kind, "CAST(expr AS its logical value type)")
        }
    }
}

fn reject(path: &str, kind: &DataType, conversion: &str) -> Result<(), ArrowError> {
    Err(ArrowError::SchemaError(format!(
        "unsupported export field {path}: {kind}; use {conversion}"
    )))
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
        reject(path, kind, "CAST(expr AS VARCHAR)")
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
