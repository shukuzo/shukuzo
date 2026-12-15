//! Query results as a table or an exported file.

use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::{Array as _, RecordBatch, RecordBatchReader};
use arrow::datatypes::{Schema, SchemaRef};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchWriter as _;
use shukuzo_node::blocking;
use shukuzo_node::cli::query::Query;
use shukuzo_node::cli::{Format, logging, output};
use shukuzo_sql::export::{self, Text, Writer};

use crate::CommandError;

pub(crate) async fn query(
    query: &Query,
    batches: Box<dyn RecordBatchReader + Send>,
    stdout: Box<dyn Write + Send>,
) -> Result<(SchemaRef, usize), CommandError> {
    match &query.output {
        Some(path) => write(path.clone(), query.format, batches).await,
        None => render(stdout, query.format, batches).await,
    }
}

/// Only the owning future can persist a completed output. Drop removes its name;
/// an in-progress batch can finish without persisting or requesting another.
async fn write(
    path: PathBuf,
    format: Format,
    batches: Box<dyn RecordBatchReader + Send>,
) -> Result<(SchemaRef, usize), CommandError> {
    output::persist(path, |file| render(file, format, batches)).await
}

/// Writes `batches` to `output` in `format` as they arrive, returning their schema and row count.
/// A table has no borders, four spaces between columns and each value's text, numbers
/// right-aligned; its columns are as wide as the header and the first batch's values, and a
/// wider value of a later batch extends its own row.
async fn render<W: Write + Send + 'static>(
    output: W,
    format: Format,
    mut batches: Box<dyn RecordBatchReader + Send>,
) -> Result<(SchemaRef, usize), CommandError> {
    let schema = batches.schema();
    let mut writer = match format {
        Format::Table => Sink::Table {
            output,
            text: Text::try_new(&schema).map_err(CommandError::Write)?,
            widths: None,
        },
        Format::Json => file(output, &schema, export::Format::Json)?,
        Format::Csv => file(output, &schema, export::Format::Csv)?,
        Format::Parquet => file(output, &schema, export::Format::Parquet)?,
    };
    let mut rows = 0;
    // Bound: each pass consumes one batch or ends the output.
    loop {
        let schema = Arc::clone(&schema);
        let next = blocking::run(move || match batches.next() {
            Some(batch) => {
                let batch = batch?;
                write_batch(&mut writer, &schema, &batch)?;
                Ok(Some((batches, writer, batch.num_rows())))
            }
            None => {
                finish(writer, &schema)?;
                Ok::<_, ArrowError>(None)
            }
        })
        .await?
        .map_err(CommandError::Write)?;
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

fn file<W: Write + Send>(
    output: W,
    schema: &SchemaRef,
    format: export::Format,
) -> Result<Sink<W>, CommandError> {
    Writer::new(output, Arc::clone(schema), format).map(Sink::File).map_err(CommandError::Write)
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
        let formatter = Text::formatter(array.as_ref(), field)?;
        let mut column = Vec::with_capacity(array.len());
        for row in 0..array.len() {
            let cell = formatter.value(row).try_to_string()?;
            column.push(
                if array.data_type().is_string() && cell == export::NULL && array.is_valid(row) {
                    format!("\"{}\"", export::NULL)
                } else {
                    cell
                },
            );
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
fn line<'cell, I: Iterator<Item = (&'cell str, bool)>>(values: I, widths: &[usize]) -> String {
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
pub(crate) fn footer(rows: usize, milliseconds: u64) -> String {
    format!(
        "\n{} in {}\n",
        logging::counted(u64::try_from(rows).expect("a row count fits in u64"), "row"),
        logging::duration(milliseconds)
    )
}

#[cfg(test)]
mod tests;
