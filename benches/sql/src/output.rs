use std::sync::Arc;

use arrow::array::{RecordBatch, StringArray, UInt32Array};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use arrow::record_batch::RecordBatchWriter;
use shukuzo_sql::export::{Format, Writer};

const ITERATIONS: u32 = 16;

pub(crate) fn finish(mut writer: impl RecordBatchWriter, batch: &RecordBatch) {
    writer.write(batch).unwrap();
    writer.close().unwrap();
}

fn write<W: RecordBatchWriter>(name: &str, batch: &RecordBatch, new: impl Fn() -> W) {
    let mut writers = (0..=ITERATIONS).map(|_| new()).collect::<Vec<_>>();
    let mut empty = writers.iter_mut();
    shukuzo_test_utils::bench::bench(name, ITERATIONS, || {
        empty.next().unwrap().write(batch).unwrap();
    });
    drop(writers);
}

fn close<W: RecordBatchWriter>(name: &str, batch: &RecordBatch, new: impl Fn() -> W) {
    let mut writers = (0..=ITERATIONS)
        .map(|_| {
            let mut writer = new();
            writer.write(batch).unwrap();
            writer
        })
        .collect::<Vec<_>>()
        .into_iter();
    shukuzo_test_utils::bench::bench(name, ITERATIONS, || {
        writers.next().unwrap().close().unwrap();
    });
}

pub(crate) fn run<W: RecordBatchWriter>(
    format: Format,
    names: [&str; 6],
    native: impl Fn(&SchemaRef) -> W,
    encoded: impl Fn(&RecordBatch, &mut Vec<u8>),
) {
    let [create, construct, writing, appending, closing, finishing] = names;
    let exported =
        |schema: &SchemaRef| Writer::try_new(std::io::sink(), schema.clone(), format).unwrap();
    let schema = batch(1, 16).schema();
    shukuzo_test_utils::bench::bench(create, ITERATIONS, || exported(&schema));
    shukuzo_test_utils::bench::bench(construct, ITERATIONS, || native(&schema));

    for (rows, bytes) in [(1, 16), (16, 16), (256, 16), (16, 256), (16, 4096)] {
        let batch = batch(rows, bytes);
        {
            let mut actual = Vec::new();
            finish(Writer::try_new(&mut actual, batch.schema(), format).unwrap(), &batch);
            let mut expected = Vec::new();
            encoded(&batch, &mut expected);
            assert_eq!(actual, expected);
        }
        let size = format!("{rows} rows of {bytes} text bytes");
        let [writing, appending, closing, finishing] =
            [writing, appending, closing, finishing].map(|name| name.replace("{size}", &size));
        write(&writing, &batch, || exported(batch.schema_ref()));
        write(&appending, &batch, || native(batch.schema_ref()));
        close(&closing, &batch, || exported(batch.schema_ref()));
        close(&finishing, &batch, || native(batch.schema_ref()));
    }
}

pub(crate) fn batch(rows: u32, bytes: usize) -> RecordBatch {
    let suffix = "x".repeat(bytes - 8);
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("number", DataType::UInt32, false),
            Field::new("text", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(UInt32Array::from_iter_values(0..rows)),
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|row| format!("{row:08x}{suffix}")),
            )),
        ],
    )
    .unwrap()
}
