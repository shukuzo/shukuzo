use crate::session::Depth;
use arrow::array::{Array, AsArray as _};
use arrow::compute::cast;
use arrow::datatypes::{
    DECIMAL32_MAX_PRECISION, DECIMAL64_MAX_PRECISION, DECIMAL128_MAX_PRECISION,
    DECIMAL256_MAX_PRECISION, DataType, Field, Fields, Float16Type, Float32Type, Float64Type,
    IntervalUnit, Schema, SchemaRef, TimeUnit,
};
use arrow::error::ArrowError;
use arrow::record_batch::{RecordBatch, RecordBatchOptions, RecordBatchWriter};
use arrow_json::writer::JsonArray;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use shukuzo_core::scale::MAX_DEPTH;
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

/// Schema validation precedes native writer construction. Every batch must keep
/// that exact schema; text formats require explicit conversions in the query.
///
pub struct Writer<W: Write + Send> {
    schema: SchemaRef,
    kind: Kind<W>,
}

impl<W: Write + Send> core::fmt::Debug for Writer<W> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Writer").field("schema", &self.schema).finish_non_exhaustive()
    }
}

enum Kind<W: Write + Send> {
    Parquet(Box<ArrowWriter<W>>),
    Json(Box<arrow_json::Writer<W, JsonArray>>),
    Csv(Box<arrow_csv::Writer<W>>),
}

impl<W: Write + Send> Writer<W> {
    /// A writer of rows of `schema` into `file`; Parquet and CSV refuse a schema with no column.
    pub fn new(file: W, schema: SchemaRef, format: Format) -> Result<Self, ArrowError> {
        if schema.fields().is_empty() && format != Format::Json {
            return Err(ArrowError::SchemaError(String::from(
                "Parquet and CSV exports require at least one selected column",
            )));
        }
        if let Some(name) = duplicate_name(schema.fields()) {
            let message = if format == Format::Json {
                format!("JSON has duplicate object key {name:?} at row; use unique field names")
            } else {
                format!("duplicate export field {name:?} at row; use unique field names")
            };
            return Err(ArrowError::SchemaError(message));
        }
        for field in schema.fields() {
            if format == Format::Parquet {
                parquet(field.data_type(), field.name(), Depth::new(MAX_DEPTH))?;
            } else {
                text_field(field)?;
            }
        }
        let kind = match format {
            Format::Parquet => {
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
            Format::Json => Kind::Json(Box::new(
                arrow_json::WriterBuilder::new().with_explicit_nulls(true).build(file),
            )),
            Format::Csv => {
                let mut writer = arrow_csv::WriterBuilder::new().build(file);
                writer.write(&RecordBatch::new_empty(Arc::clone(&schema)))?;
                Kind::Csv(Box::new(writer))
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
            Kind::Parquet(writer) => writer.write(batch)?,
            Kind::Json(writer) => {
                let batch = text(batch)?;
                // reason: a batch holds one column for each field of its schema.
                for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
                    if has_nonfinite(array.as_ref()) {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "JSON requires CAST(expr AS VARCHAR) for nonfinite numbers at {}",
                            field.name()
                        )));
                    }
                }
                writer.write(&batch)?;
            }
            Kind::Csv(writer) => {
                // reason: a batch holds one column for each field of its schema.
                for (field, array) in self.schema.fields().iter().zip(batch.columns()) {
                    if array.logical_null_count() != 0 {
                        return Err(ArrowError::InvalidArgumentError(format!(
                            "CSV has a null at {}; use COALESCE(CAST(expr AS VARCHAR), 'null')",
                            field.name()
                        )));
                    }
                }
                writer.write(&text(batch)?)?;
            }
        }
        Ok(())
    }

    fn close(self) -> Result<(), ArrowError> {
        match self.kind {
            Kind::Parquet(writer) => RecordBatchWriter::close(*writer),
            Kind::Json(writer) => writer.close(),
            Kind::Csv(writer) => RecordBatchWriter::close(*writer),
        }
    }
}

/// Whether a floating-point column holds a value that JSON cannot write.
fn has_nonfinite(array: &dyn Array) -> bool {
    match array.data_type() {
        DataType::Float16 => {
            array.as_primitive::<Float16Type>().iter().flatten().any(|value| !value.is_finite())
        }
        DataType::Float32 => {
            array.as_primitive::<Float32Type>().iter().flatten().any(|value| !value.is_finite())
        }
        DataType::Float64 => {
            array.as_primitive::<Float64Type>().iter().flatten().any(|value| !value.is_finite())
        }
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
        | DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Map(_, _)
        | DataType::RunEndEncoded(_, _) => false,
    }
}

/// Accepts a field that a text format writes as it is, and names the conversion for any other.
/// A decimal, a timestamp and a date are written with the formatter the table form prints with.
fn text_field(field: &Field) -> Result<(), ArrowError> {
    let kind = unpack(field.data_type());
    let conversion = match kind {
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
        | DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Utf8View
        | DataType::Decimal32(_, _)
        | DataType::Decimal64(_, _)
        | DataType::Decimal128(_, _)
        | DataType::Decimal256(_, _)
        | DataType::Timestamp(_, _)
        | DataType::Date32
        | DataType::Date64 => return Ok(()),
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => "encode(expr, 'hex')",
        DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Map(_, _) => "select scalar fields or use Parquet output",
        DataType::Union(_, _) => "union_tag(expr) and union_extract(expr, 'variant')",
        DataType::Time32(_)
        | DataType::Time64(_)
        | DataType::Duration(_)
        | DataType::Interval(_)
        | DataType::Dictionary(_, _)
        | DataType::RunEndEncoded(_, _) => "CAST(expr AS VARCHAR)",
    };
    Err(ArrowError::SchemaError(format!(
        "unsupported export field {}: {kind}; use {conversion}",
        field.name()
    )))
}

fn unpack(mut kind: &DataType) -> &DataType {
    while let DataType::Dictionary(_, value) = kind {
        kind = value;
    }
    kind
}

fn text(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let mut fields = Vec::with_capacity(batch.num_columns());
    let mut columns = Vec::with_capacity(batch.num_columns());
    // reason: a batch holds one column for each field of its schema.
    for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
        let kind = unpack(array.data_type());
        columns.push(if kind == array.data_type() {
            Arc::<dyn Array>::clone(array)
        } else {
            cast(array.as_ref(), kind)?
        });
        fields.push(field.as_ref().clone().with_data_type(kind.clone()));
    }
    RecordBatch::try_new_with_options(
        Arc::new(Schema::new_with_metadata(fields, batch.schema().metadata().clone())),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

fn parquet(kind: &DataType, path: &str, depth: Depth) -> Result<(), ArrowError> {
    let Some(below) = depth.descend() else {
        return Err(ArrowError::MemoryError(format!(
            "export exceeds the accepted nesting depth of {MAX_DEPTH} at {path}"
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
