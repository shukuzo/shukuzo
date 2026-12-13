use crate::export::{Format, Kind, Writer};
use arrow::array::{Array as _, AsArray as _, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Fields, Schema};
use arrow::record_batch::RecordBatchWriter as _;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use std::io::{Seek as _, SeekFrom};
use std::sync::Arc;

#[test]
fn export_parquet_row_groups_bounded() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, false)]));
    let writer = Writer::new(Vec::new(), Arc::clone(&schema), Format::Parquet).unwrap();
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
        let error = Writer::new(&mut bytes, Arc::clone(&schema), format).unwrap_err();
        assert!(format!("{error}").contains("duplicate"), "{format:?}: {error}");
        assert!(bytes.is_empty(), "{format:?}");
    }
    let mut bytes = Vec::new();
    Writer::new(&mut bytes, schema, Format::Csv).unwrap().close().unwrap();
    assert_eq!(bytes, b"\"duplicate\",\"duplicate\"\n");
}

#[test]
fn parquet_refuses_repeated_struct_members() {
    let members = vec![
        Field::new("duplicate", DataType::Int32, false),
        Field::new("duplicate", DataType::Boolean, false),
    ];
    let schema = Arc::new(Schema::new(vec![Field::new(
        "record",
        DataType::Struct(Fields::from(members)),
        false,
    )]));
    let mut bytes = Vec::new();
    let error = format!("{}", Writer::new(&mut bytes, schema, Format::Parquet).unwrap_err());
    assert!(error.contains("duplicate export field \"duplicate\" at record"), "{error}");
    assert_eq!(bytes, Vec::<u8>::new());
}
