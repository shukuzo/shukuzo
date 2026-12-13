use crate::cli::Format;
use arrow::array::{Array as _, RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchWriter as _;
use core::{error, fmt};
use shukuzo_sql::export::{NULL, Text, Writer};
use std::fs::File;
use std::io;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::task::JoinError;

/// Reasons an output is not written.
#[derive(Debug)]
pub enum OutputError {
    /// The output directory refused the temporary file.
    Create {
        /// The output directory.
        directory: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The operating system refused the output file.
    Io(io::Error),
    /// The blocking task that wrote the output did not complete.
    Join(JoinError),
    /// The output path ends in no file name.
    MissingFileName {
        /// The output path.
        path: PathBuf,
    },
    /// The written file was not moved to its name.
    Persist {
        /// The output path.
        path: PathBuf,
        /// What the operating system returned.
        source: io::Error,
    },
    /// The batches were not read or written.
    Write(ArrowError),
}

impl fmt::Display for OutputError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Create { directory, source: _ } => {
                write!(f, "cannot create output in output directory {}", directory.display())
            }
            Self::Io(source) => fmt::Display::fmt(source, f),
            Self::Join(source) => fmt::Display::fmt(source, f),
            Self::MissingFileName { path } => write!(f, "output {} names no file", path.display()),
            Self::Persist { path, source: _ } => {
                write!(f, "cannot persist output {}", path.display())
            }
            // reason: an error carried through a batch reader is the failure itself.
            Self::Write(ArrowError::ExternalError(carried)) => fmt::Display::fmt(carried, f),
            Self::Write(source) => fmt::Display::fmt(source, f),
        }
    }
}

impl error::Error for OutputError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self {
            Self::Create { directory: _, source } | Self::Persist { path: _, source } => {
                Some(source)
            }
            Self::Io(source) => error::Error::source(source),
            Self::Join(source) => error::Error::source(source),
            Self::MissingFileName { path: _ } => None,
            Self::Write(ArrowError::ExternalError(carried)) => carried.source(),
            Self::Write(source) => error::Error::source(source),
        }
    }
}

impl From<io::Error> for OutputError {
    fn from(source: io::Error) -> Self {
        Self::Io(source)
    }
}

impl From<JoinError> for OutputError {
    fn from(source: JoinError) -> Self {
        Self::Join(source)
    }
}

impl From<ArrowError> for OutputError {
    fn from(source: ArrowError) -> Self {
        Self::Write(source)
    }
}

/// Only the owning future can persist a completed output. Drop removes its name;
/// an in-progress batch can finish without persisting or requesting another.
pub async fn write(
    path: PathBuf,
    format: Format,
    batches: Box<dyn RecordBatchReader + Send>,
) -> Result<(SchemaRef, usize), OutputError> {
    persist(path, |file| render(file, format, batches)).await
}

pub async fn bytes(path: PathBuf, bytes: Vec<u8>) -> Result<(), OutputError> {
    persist(path, async |mut file| {
        crate::blocking::run(move || file.write_all(&bytes)).await??;
        Ok(())
    })
    .await
}

async fn persist<T>(
    path: PathBuf,
    operation: impl AsyncFnOnce(File) -> Result<T, OutputError>,
) -> Result<T, OutputError> {
    let parent = match path.parent() {
        // reason: `Path::parent` states a bare file name's directory, the current one, as empty.
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => return Err(OutputError::MissingFileName { path: path.clone() }),
    };
    let temporary = tempfile::NamedTempFile::new_in(parent)
        .map_err(|source| OutputError::Create { directory: parent.to_path_buf(), source })?;
    let result = operation(temporary.as_file().try_clone()?).await?;
    shukuzo_store::sync::file(shukuzo_store::sync::issue, temporary.as_file(), temporary.path());
    let _ = temporary
        .persist(&path)
        .map_err(|error| OutputError::Persist { path: path.clone(), source: error.error })?;
    shukuzo_store::sync::directory(shukuzo_store::sync::issue, parent);
    Ok(result)
}

/// Writes `batches` to `output` in `format` as they arrive, returning their schema and row count.
/// A table has no borders, four spaces between columns and each value's text, numbers
/// right-aligned; its columns are as wide as the header and the first batch's values, and a
/// wider value of a later batch extends its own row.
pub(crate) async fn render<W: Write + Send + 'static>(
    output: W,
    format: Format,
    mut batches: Box<dyn RecordBatchReader + Send>,
) -> Result<(SchemaRef, usize), OutputError> {
    let schema = batches.schema();
    let mut writer = match format {
        Format::Table => Sink::Table { output, text: Text::new(&schema)?, widths: None },
        Format::File(format) => Sink::File(Writer::new(output, Arc::clone(&schema), format)?),
    };
    let mut rows = 0;
    loop {
        let schema = Arc::clone(&schema);
        let next = crate::blocking::run(move || -> Result<_, ArrowError> {
            match batches.next() {
                Some(batch) => {
                    let batch = batch?;
                    write_batch(&mut writer, &schema, &batch)?;
                    Ok(Some((batches, writer, batch.num_rows())))
                }
                None => {
                    finish(writer, &schema)?;
                    Ok(None)
                }
            }
        })
        .await??;
        match next {
            Some((returned, held, batch)) => {
                (batches, writer) = (returned, held);
                rows += batch;
            }
            None => break,
        }
    }
    Ok((schema, rows))
}

/// A table's output and text with its column widths once the first batch has fixed them, or a
/// file writer.
enum Sink<W: Write + Send> {
    Table { output: W, text: Text, widths: Option<Vec<usize>> },
    File(Writer<W>),
}

/// Writes `batch` to `writer`, fixing a table's column widths by the first batch.
fn write_batch<W: Write + Send>(
    writer: &mut Sink<W>,
    schema: &Schema,
    batch: &RecordBatch,
) -> Result<(), ArrowError> {
    let rows = batch.num_rows();
    match writer {
        Sink::Table { output, text, widths } => {
            let values = values(text, schema, batch)?;
            let table = match widths {
                Some(widths) => lines(schema, &values, widths, rows),
                None => {
                    let fitted = fit(schema, &values);
                    let mut table = header(schema, &fitted);
                    table.push_str(&lines(schema, &values, &fitted, rows));
                    *widths = Some(fitted);
                    table
                }
            };
            output.write_all(table.as_bytes())?;
        }
        Sink::File(writer) => writer.write(batch)?,
    }
    Ok(())
}

/// Ends the output: a table with no batch still has its header.
fn finish<W: Write + Send>(writer: Sink<W>, schema: &Schema) -> Result<(), ArrowError> {
    match writer {
        Sink::Table { mut output, text: _, widths } => {
            if widths.is_none() {
                output.write_all(header(schema, &fit(schema, &[])).as_bytes())?;
            }
            output.flush()?;
        }
        Sink::File(writer) => writer.close()?,
    }
    Ok(())
}

/// Columns of a table are separated by this.
const GAP: &str = "    ";

/// `batch`'s values as shown, by column; a text equal to NULL is quoted apart from a NULL.
fn values(
    text: &Text,
    schema: &Schema,
    batch: &RecordBatch,
) -> Result<Vec<Vec<String>>, ArrowError> {
    let columns = text.columns(batch)?;
    let mut values = Vec::with_capacity(columns.len());
    // reason: the batch and its reader share the same columns.
    for (field, array) in schema.fields().iter().zip(&columns) {
        let formatter = text.formatter(array.as_ref(), field)?;
        let mut column = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            let cell = formatter.value(row).try_to_string()?;
            column.push(if array.data_type().is_string() && cell == NULL && array.is_valid(row) {
                format!("\"{NULL}\"")
            } else {
                cell
            });
        }
        values.push(column);
    }
    Ok(values)
}

/// Each column's width: its name's, or its widest value's in `values`.
fn fit(schema: &Schema, values: &[Vec<String>]) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(index, field)| {
            values
                .get(index)
                .into_iter()
                .flatten()
                .map(|value| value.chars().count())
                .fold(field.name().chars().count(), usize::max)
        })
        .collect()
}

/// `values` padded to `width`, numbers on the right; a wider value keeps its width.
fn line<'cell>(values: impl Iterator<Item = (&'cell str, bool)>, widths: &[usize]) -> String {
    let mut line = Vec::new();
    // reason: a row holds one value for each column width.
    for ((value, right), width) in values.zip(widths) {
        let pad = " ".repeat(width.saturating_sub(value.chars().count()));
        line.push(if right { format!("{pad}{value}") } else { format!("{value}{pad}") });
    }
    format!("{}\n", line.join(GAP).trim_ascii_end())
}

fn header(schema: &Schema, widths: &[usize]) -> String {
    line(schema.fields().iter().map(|field| (field.name().as_str(), false)), widths)
}

fn lines(schema: &Schema, values: &[Vec<String>], widths: &[usize], rows: usize) -> String {
    let mut text = String::new();
    for row in 0..rows {
        // reason: a batch has one column of values for each field of its schema.
        let cells = values.iter().zip(schema.fields()).map(|(column, field)| {
            (
                column.get(row).expect("every column holds a value for each row").as_str(),
                field.data_type().is_numeric(),
            )
        });
        text.push_str(&line(cells, widths));
    }
    text
}

/// The footer of a table: its row count and the query's time.
pub fn footer(rows: usize, milliseconds: u64) -> String {
    format!(
        "\n{} in {}\n",
        crate::cli::logging::counted(u64::try_from(rows).expect("a row count fits in u64"), "row"),
        crate::cli::logging::duration(milliseconds)
    )
}

#[cfg(test)]
mod tests;
