use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, AsArray as _, Date32Array, DurationMillisecondArray, DurationSecondArray,
    Float16Array, Float32Array, ListArray, RecordBatch, StringArray, StructArray,
    TimestampSecondArray,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{ArrowPrimitiveType, DataType, Field, Float16Type, Schema};
use arrow::error::ArrowError;
use arrow::record_batch::RecordBatchWriter as _;

use crate::export::{self, Format, Kind, Text, Writer};
use crate::history;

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
    Arc::new(StringArray::from_iter_values([word]))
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
    let values = batch.columns().iter().map(|column| {
        let json = export::json(&[Arc::clone(column)]).unwrap();
        json.as_string::<i32>().value(0).to_owned()
    });
    let [items, module] = values.collect::<Vec<_>>().try_into().unwrap();
    assert_eq!(export(Format::Json), format!(r#"[{{"items":{items},"Module":{module}}}]"#));
}

#[tokio::test]
async fn to_json_takes_every_value() {
    let (_directory, store) = history::tests::genesis_store(1);
    let mut session = history::tests::session(&store).await;
    let sql = "SELECT to_json(named_struct('a', X'07', 'b', NULL, 'c', [substr('xyz', 2)])), \
               to_json(block), to_json(NULL) FROM blocks";
    let row = history::tests::rows(&mut session, sql).await;
    let values: Vec<_> = row
        .columns()
        .iter()
        .map(|column| column.as_string::<i32>().iter().next().unwrap())
        .collect();
    assert_eq!(values, [Some(r#"{"a":"0x07","b":null,"c":["yz"]}"#), Some("0"), None]);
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

#[test]
fn every_format_refuses_a_batch_of_another_schema() {
    let batch = |name| RecordBatch::try_from_iter([(name, text("row"))]).unwrap();
    for format in [Format::Parquet, Format::Json, Format::Csv] {
        let mut writer = Writer::try_new(Vec::new(), batch("value").schema(), format).unwrap();
        writer.write(&batch("value")).unwrap();
        let error = writer.write(&batch("other")).unwrap_err();
        assert!(
            matches!(error, ArrowError::SchemaError(ref reason)
                if reason == "export batch schema differs from the query schema"),
            "{format:?}: {error}"
        );
    }
}

#[test]
fn text_formats_refuse_view_columns() {
    let item = Arc::new(Field::new("item", DataType::BinaryView, true));
    for kind in [DataType::Utf8View, DataType::List(item)] {
        let schema = Arc::new(Schema::new(vec![Field::new("viewed", kind, true)]));
        for format in [Format::Json, Format::Csv] {
            let mut bytes = Vec::new();
            let error = Writer::try_new(&mut bytes, Arc::clone(&schema), format).unwrap_err();
            assert!(
                format!("{error}").contains("the column viewed is too deeply nested"),
                "{error}"
            );
            assert_eq!(bytes, [0_u8; 0]);
        }
    }
}

#[test]
fn json_is_one_array_over_every_batch_and_holds_only_finite_numbers() {
    let json = |batches: &[ArrayRef]| {
        let schema = Schema::new(vec![Field::new("value", batches[0].data_type().clone(), true)]);
        let schema = Arc::new(schema);
        let mut bytes = Vec::new();
        let mut writer = Writer::try_new(&mut bytes, Arc::clone(&schema), Format::Json).unwrap();
        for column in batches {
            let batch =
                RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(column)]).unwrap();
            writer.write(&batch)?;
        }
        writer.close().unwrap();
        Ok::<_, ArrowError>(serde_json::from_slice::<serde_json::Value>(&bytes).unwrap())
    };
    let numbers = |values: Vec<f32>| -> ArrayRef { Arc::new(Float32Array::from(values)) };
    assert_eq!(json(&[numbers(Vec::new())]).unwrap(), serde_json::json!([]));
    assert_eq!(
        json(&[numbers(vec![1.0]), numbers(Vec::new()), numbers(vec![2.0, 3.0])]).unwrap(),
        serde_json::json!([{"value": 1.0}, {"value": 2.0}, {"value": 3.0}])
    );
    let half = <Float16Type as ArrowPrimitiveType>::Native::NEG_INFINITY;
    for column in [numbers(vec![1.0, f32::NAN]), Arc::new(Float16Array::from(vec![half]))] {
        let error = json(&[column]).unwrap_err();
        assert!(
            matches!(error, ArrowError::InvalidArgumentError(ref reason)
                if reason == "JSON cannot write nonfinite numbers at value"),
            "{error}"
        );
    }
}
