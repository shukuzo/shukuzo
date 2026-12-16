use std::io::{Seek as _, SeekFrom};
use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, Date32Array, DurationMillisecondArray, DurationSecondArray,
    ListArray, RecordBatch, StringArray, StringViewArray, StructArray, TimestampSecondArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchWriter as _;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::export::{self, Format, Kind, Text, Writer};

#[test]
fn export_parquet_row_groups_bounded() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, false)]));
    let writer = Writer::try_new(Vec::new(), Arc::clone(&schema), Format::Parquet).unwrap();
    let Kind::Parquet(writer) = writer.kind else {
        panic!("Parquet export constructed another format");
    };
    let (writer, _) = writer.into_serialized_writer().unwrap();
    let properties = writer.properties().as_ref().clone();
    assert_eq!(properties.max_row_group_bytes(), Some(128 << 20));
    let _ = writer.close().unwrap();

    let expected: Vec<_> = (0..100).map(|row| format!("{row:0>100}")).collect();
    for bytes in [None, Some(3500)] {
        let properties = properties
            .clone()
            .into_builder()
            .set_max_row_group_row_count(None)
            .set_max_row_group_bytes(bytes)
            .build();
        let mut file = tempfile::tempfile().unwrap();
        let mut writer = Writer {
            schema: Arc::clone(&schema),
            kind: Kind::Parquet(Box::new(
                ArrowWriter::try_new(
                    file.try_clone().unwrap(),
                    Arc::clone(&schema),
                    Some(properties),
                )
                .unwrap(),
            )),
        };
        for rows in expected.chunks(10) {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from_iter_values(rows))],
            )
            .unwrap();
            writer.write(&batch).unwrap();
        }
        writer.close().unwrap();
        let _ = file.seek(SeekFrom::Start(0)).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
        if bytes.is_some() {
            assert!(reader.metadata().num_row_groups() > 1);
        } else {
            assert_eq!(reader.metadata().num_row_groups(), 1);
        }
        assert_eq!(reader.metadata().file_metadata().num_rows(), 100);
        let actual: Vec<_> = reader
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let values = batch.column(0).as_string::<i32>();
                assert_eq!(values.null_count(), 0);
                values.iter().map(|value| value.unwrap().to_owned()).collect::<Vec<_>>()
            })
            .collect();
        assert_eq!(actual, expected);
    }
}

#[test]
fn exports_refuse_repeated_column_names_before_writing() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("duplicate", DataType::Int32, false),
        Field::new("duplicate", DataType::Boolean, false),
    ]));
    for format in [Format::Json, Format::Parquet] {
        let mut bytes = Vec::new();
        let error = Writer::try_new(&mut bytes, Arc::clone(&schema), format).unwrap_err();
        assert!(format!("{error}").contains("duplicate"), "{format:?}: {error}");
        assert!(bytes.is_empty(), "{format:?}");
    }
    let mut bytes = Vec::new();
    Writer::try_new(&mut bytes, Arc::clone(&schema), Format::Csv).unwrap().close().unwrap();
    assert_eq!(bytes, b"\"duplicate\",\"duplicate\"\n");
    let members = schema.fields().clone();
    let schema =
        Arc::new(Schema::new(vec![Field::new("record", DataType::Struct(members), false)]));
    let mut bytes = Vec::new();
    let error = format!("{}", Writer::try_new(&mut bytes, schema, Format::Parquet).unwrap_err());
    assert!(error.contains("duplicate export field \"duplicate\" at record"), "{error}");
    assert_eq!(bytes, Vec::<u8>::new());
}

fn text(word: &str) -> ArrayRef {
    Arc::new(StringViewArray::from_iter_values([word]))
}

#[test]
fn nested_text_survives_each_outer_format() {
    let values = [None, Some(""), Some("NULL"), Some("a, {b}"), Some("\"\n\\")];
    let strings: ArrayRef = Arc::new(StringArray::from_iter(values));
    let list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::Utf8, true)),
        OffsetBuffer::from_lengths([values.len()]),
        strings,
        None,
    ));
    let payload = export::value_text(list.as_ref(), 0).unwrap();
    assert_eq!(payload, r#"[NULL, "", "NULL", "a, {b}", "\"\n\\"]"#);
    let error = RecordBatch::try_from_iter([
        ("pallet", text("Example")),
        ("name", text("Rejected")),
        ("value", text(payload.as_str())),
    ])
    .unwrap();
    let module: ArrayRef = Arc::new(StructArray::from(error));
    let batch = RecordBatch::try_from_iter([("items", list), ("Module", module)]).unwrap();
    let expected = format!(r#"{{pallet: "Example", name: "Rejected", value: {payload:?}}}"#);
    // reason: one expected string per column of the two-column batch.
    for (column, plain) in batch.columns().iter().zip([&payload, &expected]) {
        let display = Text::formatter(column.as_ref()).unwrap();
        assert_eq!(display.value(0).try_to_string().unwrap(), *plain);
        assert_eq!(export::value_text(column.as_ref(), 0).unwrap(), *plain);
    }
    let export = |format| {
        let mut bytes = Vec::new();
        let mut writer = Writer::try_new(&mut bytes, batch.schema(), format).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        String::from_utf8(bytes).unwrap()
    };

    assert_eq!(
        export(Format::Csv),
        format!(
            "\"items\",\"Module\"\n\"{}\",\"{}\"\n",
            payload.replace('"', "\"\""),
            expected.replace('"', "\"\"")
        )
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&export(Format::Json)).unwrap(),
        serde_json::json!([{"items": values, "Module": {
            "pallet": "Example", "name": "Rejected", "value": payload
        }}])
    );
}

#[test]
fn an_unprintable_time_refuses_the_batch_before_writing_rows() {
    let date: ArrayRef = Arc::new(Date32Array::from(vec![None, Some(i32::MAX)]));
    let time: ArrayRef = Arc::new(TimestampSecondArray::from(vec![Some(0), Some(i64::MAX)]));
    let seconds: ArrayRef = Arc::new(DurationSecondArray::from(vec![0, i64::MAX]));
    let millis: ArrayRef = Arc::new(DurationMillisecondArray::from(vec![0, i64::MIN]));
    let text: ArrayRef =
        Arc::new(StringArray::from(vec!["x".repeat(export::BUFFER_BYTES), String::new()]));
    for (column, value) in
        [(date, i64::from(i32::MAX)), (time, i64::MAX), (seconds, i64::MAX), (millis, i64::MIN)]
    {
        assert!(matches!(Text::formatter(column.as_ref()), Err(ArrowError::CastError(_))));
        let inner = RecordBatch::try_from_iter([("when", column)]).unwrap();
        let nested: ArrayRef = Arc::new(StructArray::from(inner));
        let error = export::value_text(nested.as_ref(), 1).unwrap_err();
        assert!(matches!(error, ArrowError::CastError(_)), "{error}");
        let batch =
            RecordBatch::try_from_iter([("text", Arc::clone(&text)), ("nested", nested)]).unwrap();
        let mut csv = Vec::new();
        let mut writer = Writer::try_new(&mut csv, batch.schema(), Format::Csv).unwrap();
        let error = writer.write(&batch).unwrap_err();
        assert!(matches!(error, ArrowError::CastError(_)), "{error}");
        drop(writer);
        assert_eq!(csv, b"\"text\",\"nested\"\n");
        let mut bytes = Vec::new();
        let mut writer = Writer::try_new(&mut bytes, batch.schema(), Format::Json).unwrap();
        let error = writer.write(&batch).unwrap_err();
        assert!(
            matches!(error, ArrowError::InvalidArgumentError(ref reason)
            if reason == &format!("JSON cannot print {value} as a time in when")),
            "{error}"
        );
        drop(writer);
        assert_eq!(bytes, Vec::<u8>::new());
    }
}
