use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Decimal256Array, DictionaryArray, FixedSizeListArray, Float64Array, Int8Array, StringArray,
    StructArray, TimestampMillisecondArray, UInt32Array, UInt64Array,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{
    DataType, Field, Int8Type, IntervalUnit, Schema, TimeUnit, UnionFields, UnionMode, i256,
};
use arrow::record_batch::{RecordBatch, RecordBatchWriter as _};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::execution::context::SessionContext;
use frame_decode::storage::StorageInfo;
use parity_scale_codec::Encode as _;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scale_info::meta_type;
use shukuzo_sql::export::{Format, Writer};
use shukuzo_store::schema::Storage;
use std::fs::File;
use std::io::{Read as _, Seek as _, SeekFrom};
use std::sync::Arc;

#[expect(trivial_numeric_casts, reason = "the derived Encode casts each variant index to usize")]
mod shapes;

use shapes::{Choice, Tree};

fn encoded(ty: scale_info::MetaType, values: Vec<Vec<u8>>) -> RecordBatch {
    let mut registry = scale_info::Registry::new();
    let value_id = registry.register_type(&ty).id;
    let storage = Arc::new(
        Storage::new(
            ([1; 32], Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()))),
            &StorageInfo {
                keys: Vec::new().into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let rows = values.len();
    let raw = RecordBatch::try_new(
        shukuzo_store::schema::raw("suffix", "value"),
        vec![
            Arc::new(BinaryArray::from_iter_values((0..rows).map(|_| -> &[u8] { &[] }))),
            Arc::new(UInt32Array::from_iter_values(0..u32::try_from(rows).unwrap())),
            Arc::new(BooleanArray::from(vec![false; rows])),
            Arc::new(BinaryArray::from_iter_values(values)),
        ],
    )
    .unwrap();
    let schema = storage.fields();
    let batches = storage
        .decode_batches(raw, shukuzo_core::memory::Charge::default())
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .unwrap();
    let batch = concat_batches(&schema, &batches).unwrap();
    let schema = Arc::new(schema.as_ref().clone().with_metadata(std::collections::HashMap::from(
        [("shukuzo.status".into(), "{\"inputs\":[],\"generated\":true}".into())],
    )));
    batch.with_schema(schema).unwrap()
}

fn write(batch: &RecordBatch, format: Format) -> File {
    let mut file = tempfile::tempfile().unwrap();
    let mut writer = Writer::new(file.try_clone().unwrap(), batch.schema(), format).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    let _ = file.seek(SeekFrom::Start(0)).unwrap();
    file
}

fn bytes(mut file: File) -> Vec<u8> {
    let mut bytes = Vec::new();
    let _ = file.read_to_end(&mut bytes).unwrap();
    bytes
}

fn roundtrip(batch: &RecordBatch) {
    let reader = ParquetRecordBatchReaderBuilder::try_new(write(batch, Format::Parquet)).unwrap();
    assert_eq!(reader.schema(), &batch.schema());
    let actual = reader.build().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(concat_batches(&batch.schema(), &actual).unwrap(), *batch);
}

#[tokio::test]
async fn exports_lossless() {
    let cases = [
        encoded(
            meta_type::<Option<Option<()>>>(),
            vec![None::<Option<()>>.encode(), Some(None::<()>).encode(), Some(Some(())).encode()],
        ),
        encoded(
            meta_type::<Choice>(),
            vec![
                Choice::Empty.encode(),
                Choice::Optional(None).encode(),
                Choice::Optional(Some(None)).encode(),
                Choice::Optional(Some(Some(()))).encode(),
                Choice::Flag(false).encode(),
                Choice::Flag(true).encode(),
            ],
        ),
        encoded(
            meta_type::<Tree>(),
            vec![
                Tree::End(7).encode(),
                Tree::Next(Box::new(Tree::End(9))).encode(),
                Tree::Next(Box::new(Tree::Next(Box::new(Tree::End(u16::MAX))))).encode(),
            ],
        ),
    ];
    for batch in cases {
        roundtrip(&batch);
        for format in [Format::Json, Format::Csv] {
            let error = Writer::new(tempfile::tempfile().unwrap(), batch.schema(), format)
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("value") && error.contains("select scalar fields"), "{error}");
        }
    }
    let context = SessionContext::new();
    let amount: ArrayRef = Arc::new(
        Decimal256Array::from(vec![
            Some(u128::MAX.to_string().parse::<i256>().unwrap()),
            Some(i256::from_i128(i128::MIN)),
            None,
        ])
        .with_precision_and_scale(39, 0)
        .unwrap(),
    );
    let binary: ArrayRef =
        Arc::new(BinaryArray::from(vec![Some(&b"\0\xff"[..]), Some(&b""[..]), None]));
    let batch = RecordBatch::try_from_iter([("amount", amount), ("bytes", binary)]).unwrap();
    roundtrip(&batch);
    let _ = context.register_batch("input", batch).unwrap();
    let selected = context.sql("SELECT COALESCE(CAST(amount AS VARCHAR), 'null') AS amount, COALESCE(encode(bytes, 'hex'), 'null') AS bytes FROM input")
        .await.unwrap().collect().await.unwrap();
    let selected = concat_batches(&selected[0].schema(), &selected).unwrap();
    let json: serde_json::Value =
        serde_json::from_slice(&bytes(write(&selected, Format::Json))).unwrap();
    assert_eq!(
        json,
        serde_json::json!([
            {"amount": u128::MAX.to_string(), "bytes": "00ff"},
            {"amount": i128::MIN.to_string(), "bytes": ""},
            {"amount": "null", "bytes": "null"},
        ])
    );
    let csv = String::from_utf8(bytes(write(&selected, Format::Csv))).unwrap();
    assert!(csv.contains(&u128::MAX.to_string()));
    assert!(csv.contains(&i128::MIN.to_string()));
    assert!(csv.contains(",00ff\n") && csv.ends_with("null,null\n"), "{csv}");
}

#[test]
fn export_refuses_unsupported_fields_before_writing() {
    let union = DataType::Union(
        UnionFields::try_new([0], [Field::new("unit", DataType::Boolean, true)]).unwrap(),
        UnionMode::Dense,
    );
    let unsupported = [
        union,
        DataType::FixedSizeBinary(0),
        DataType::Interval(IntervalUnit::MonthDayNano),
        DataType::Time32(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Second),
        DataType::Decimal256(77, 0),
        DataType::Decimal128(38, -1),
        DataType::Struct(Vec::<Field>::new().into()),
        DataType::Map(
            Arc::new(Field::new("entries", DataType::Struct(Vec::<Field>::new().into()), false)),
            false,
        ),
        DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Boolean)),
        DataType::RunEndEncoded(
            Arc::new(Field::new("run_ends", DataType::Int32, false)),
            Arc::new(Field::new("values", DataType::Int64, true)),
        ),
    ];
    for kind in unsupported {
        let field = Field::new(
            "nested",
            DataType::Struct(
                vec![
                    Field::new("first", kind, true),
                    Field::new("later", DataType::FixedSizeBinary(0), true),
                ]
                .into(),
            ),
            true,
        );
        let mut file = tempfile::tempfile().unwrap();
        let error = Writer::new(
            file.try_clone().unwrap(),
            Arc::new(Schema::new(vec![field])),
            Format::Parquet,
        )
        .err()
        .unwrap();
        assert!(shukuzo_core::error::report(&error).contains("nested.first"), "{error}");
        assert_eq!(file.seek(SeekFrom::End(0)).unwrap(), 0);
    }
    for (kind, conversion) in [
        (DataType::Binary, "encode(expr, 'hex')"),
        (DataType::Duration(TimeUnit::Millisecond), "CAST(expr AS VARCHAR)"),
    ] {
        for format in [Format::Json, Format::Csv] {
            let schema = Arc::new(Schema::new(vec![Field::new("first", kind.clone(), true)]));
            let error = Writer::new(tempfile::tempfile().unwrap(), schema, format)
                .err()
                .unwrap()
                .to_string();
            assert!(error.contains("export field first") && error.contains(conversion), "{error}");
        }
    }
    let duplicate = Arc::new(Schema::new(vec![
        Field::new("x", DataType::Int32, true),
        Field::new("x", DataType::Int32, true),
    ]));
    assert!(
        Writer::new(tempfile::tempfile().unwrap(), duplicate, Format::Json)
            .err()
            .map(|error| shukuzo_core::error::report(&error))
            .unwrap()
            .contains("duplicate object key")
    );
    let mut field = Field::new("leaf", DataType::Boolean, true);
    for _ in 0..shukuzo_core::scale::MAX_DEPTH {
        field = Field::new("nested", DataType::Struct(vec![field].into()), true);
    }
    assert!(
        Writer::new(
            tempfile::tempfile().unwrap(),
            Arc::new(Schema::new(vec![field])),
            Format::Parquet
        )
        .err()
        .map(|error| shukuzo_core::error::report(&error))
        .unwrap()
        .contains("nesting depth")
    );
}

#[test]
fn text_export_prints_decimals_and_times_as_the_table_does() {
    let quotient: ArrayRef = Arc::new(
        Decimal128Array::from(vec![70_000_000_000_000_000])
            .with_precision_and_scale(38, 16)
            .unwrap(),
    );
    let wide: ArrayRef = Arc::new(
        Decimal256Array::from(vec![i256::from_i128(-1_500)])
            .with_precision_and_scale(76, 3)
            .unwrap(),
    );
    let time: ArrayRef = Arc::new(TimestampMillisecondArray::from(vec![20]).with_timezone("UTC"));
    let day: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    let batch = RecordBatch::try_from_iter([
        ("quotient", quotient),
        ("wide", wide),
        ("time", time),
        ("day", day),
    ])
    .unwrap();
    // reason: the table form prints each value with this formatter and these options.
    let options = FormatOptions::default();
    let table: Vec<String> = batch
        .columns()
        .iter()
        .map(|column| {
            ArrayFormatter::try_new(column.as_ref(), &options).unwrap().value(0).to_string()
        })
        .collect();
    assert_eq!(table, ["7.0000000000000000", "-1.500", "1970-01-01T00:00:00.020Z", "1970-01-02"]);
    assert_eq!(
        String::from_utf8(bytes(write(&batch, Format::Csv))).unwrap(),
        format!("quotient,wide,time,day\n{}\n", table.join(","))
    );
    assert_eq!(
        String::from_utf8(bytes(write(&batch, Format::Json))).unwrap().trim(),
        format!(
            r#"[{{"quotient":{},"wide":{},"time":"{}","day":"{}"}}]"#,
            table[0], table[1], table[2], table[3]
        )
    );
}

#[test]
fn text_export_preserves_selected_dictionary_values() {
    let values: ArrayRef =
        Arc::new(Float64Array::from(vec![Some(1.25), None, Some(f64::INFINITY)]));
    let keys = Int8Array::from(vec![Some(0), None, Some(1)]);
    let dictionary = DictionaryArray::<Int8Type>::try_new(keys, values).unwrap();
    let dictionary: ArrayRef = Arc::new(dictionary);
    let integer: ArrayRef = Arc::new(UInt64Array::from(vec![0, u64::MAX, 1]));
    let batch = RecordBatch::try_from_iter([("value", dictionary), ("integer", integer)]).unwrap();
    let json: serde_json::Value =
        serde_json::from_slice(&bytes(write(&batch, Format::Json))).unwrap();
    assert_eq!(
        json,
        serde_json::json!([
            {"value":1.25,"integer":0}, {"value":null,"integer":u64::MAX}, {"value":null,"integer":1},
        ])
    );
    let nan: ArrayRef = Arc::new(Float64Array::from(vec![f64::NAN]));
    let bad = RecordBatch::try_from_iter([("value", nan)]).unwrap();
    let mut writer =
        Writer::new(tempfile::tempfile().unwrap(), bad.schema(), Format::Json).unwrap();
    assert!(writer.write(&bad).unwrap_err().to_string().contains("nonfinite"));
    let mut writer =
        Writer::new(tempfile::tempfile().unwrap(), batch.schema(), Format::Csv).unwrap();
    assert!(writer.write(&batch).unwrap_err().to_string().contains("CSV has a null at value"));
    let values: ArrayRef = Arc::new(StringArray::from(vec![
        None,
        Some(""),
        Some("null"),
        Some("\u{d55c}\u{ae00},\"\n"),
    ]));
    let dictionary =
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![1, 2, 3]), values).unwrap();
    let dictionary: ArrayRef = Arc::new(dictionary);
    let batch = RecordBatch::try_from_iter([("value", dictionary)]).unwrap();
    let csv = String::from_utf8(bytes(write(&batch, Format::Csv))).unwrap();
    assert!(csv.contains("null\n") && csv.contains("\"\u{d55c}\u{ae00},\"\"\n\""), "{csv}");
    let inner: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0, 1, 2]),
            Arc::new(Float64Array::from(vec![Some(1.5), Some(2.5), None])),
        )
        .unwrap(),
    );
    let nested =
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0, 1, 0]), inner).unwrap();
    let text: ArrayRef = Arc::new(StringArray::from(vec!["", "null", "\"quoted\",\n whitespace "]));
    let number: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, f64::INFINITY, f64::NAN]));
    let nested: ArrayRef = Arc::new(nested);
    let batch =
        RecordBatch::try_from_iter([("text", text), ("number", number), ("nested", nested)])
            .unwrap();
    let schema = Arc::new(Schema::new(
        batch
            .schema()
            .fields()
            .iter()
            .map(|field| Field::new(field.name(), DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let actual = arrow_csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_null_regex(r"\b\B".parse().unwrap())
        .build(write(&batch, Format::Csv))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let actual = concat_batches(&schema, &actual).unwrap();
    let column = |index: usize| actual.column(index).as_string::<i32>();
    assert_eq!(column(0), &StringArray::from(vec!["", "null", "\"quoted\",\n whitespace "]));
    assert_eq!(column(1).value(0).parse::<f64>().unwrap().to_bits(), (-0.0_f64).to_bits());
    assert_eq!(column(1).value(1).parse::<f64>().unwrap(), f64::INFINITY);
    assert!(column(1).value(2).parse::<f64>().unwrap().is_nan());
    assert_eq!(column(2), &StringArray::from(vec!["1.5", "2.5", "1.5"]));
}

#[test]
fn export_parquet_preserves_accepted_types() {
    let integers: ArrayRef =
        Arc::new(arrow::array::Int64Array::from(vec![Some(-1), None, Some(7)]));
    let unsigned: ArrayRef = Arc::new(UInt64Array::from(vec![Some(0), None, Some(7)]));
    let mut arrays = Vec::new();
    for kind in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float16,
        DataType::Float32,
        DataType::Float64,
        DataType::Decimal32(9, 0),
        DataType::Decimal64(18, 0),
        DataType::Decimal128(18, 0),
        DataType::Decimal128(38, 0),
        DataType::Decimal256(18, 0),
        DataType::Decimal256(76, 0),
        DataType::Date32,
        DataType::Date64,
        DataType::Time32(TimeUnit::Second),
        DataType::Time32(TimeUnit::Millisecond),
        DataType::Time64(TimeUnit::Microsecond),
        DataType::Time64(TimeUnit::Nanosecond),
    ] {
        let input = if kind.is_unsigned_integer() { &unsigned } else { &integers };
        let input = if matches!(kind, DataType::Time32(_)) {
            arrow::compute::cast(input.as_ref(), &DataType::Int32).unwrap()
        } else {
            input.clone()
        };
        arrays.push(arrow::compute::cast(input.as_ref(), &kind).unwrap());
    }
    for unit in
        [TimeUnit::Second, TimeUnit::Millisecond, TimeUnit::Microsecond, TimeUnit::Nanosecond]
    {
        for kind in [
            DataType::Duration(unit),
            DataType::Timestamp(unit, None),
            DataType::Timestamp(unit, Some("UTC".into())),
        ] {
            arrays.push(arrow::compute::cast(integers.as_ref(), &kind).unwrap());
        }
    }
    arrays.push(Arc::new(arrow::array::IntervalYearMonthArray::from(vec![
        Some(-1),
        None,
        Some(7),
    ])));
    arrays.push(Arc::new(arrow::array::IntervalDayTimeArray::from(vec![
        Some(arrow::datatypes::IntervalDayTime::new(-1, 7)),
        None,
        Some(arrow::datatypes::IntervalDayTime::new(3, -7)),
    ])));
    let strings = StringArray::from(vec![Some(""), None, Some("\u{d55c}\u{ae00}")]);
    for kind in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
        arrays.push(arrow::compute::cast(&strings, &kind).unwrap());
    }
    let binary = BinaryArray::from(vec![Some(&b""[..]), None, Some(&b"\0\xff"[..])]);
    for kind in [DataType::Binary, DataType::LargeBinary, DataType::BinaryView] {
        arrays.push(arrow::compute::cast(&binary, &kind).unwrap());
    }
    arrays.push(Arc::new(
        arrow::array::FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            [Some(&b"ab"[..]), None, Some(&b"cd"[..])].into_iter(),
            2,
        )
        .unwrap(),
    ));
    arrays.push(Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])));
    arrays.push(Arc::new(arrow::array::NullArray::new(3)));
    for values in arrays.clone() {
        let kind = values.data_type();
        if matches!(
            kind,
            DataType::Null
                | DataType::Boolean
                | DataType::Float16
                | DataType::Interval(_)
                | DataType::Utf8View
                | DataType::BinaryView
        ) || matches!(kind, DataType::Decimal128(precision,_) | DataType::Decimal256(precision,_) if *precision > 18)
        {
            continue;
        }
        arrays.push(Arc::new(
            DictionaryArray::<Int8Type>::try_new(
                Int8Array::from(vec![Some(2), None, Some(0)]),
                values,
            )
            .unwrap(),
        ));
    }
    let lists =
        arrow::array::ListArray::from_iter_primitive::<arrow::datatypes::Int32Type, _, _>([
            Some(vec![Some(7), None]),
            None,
            Some(Vec::new()),
        ]);
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    for kind in [
        DataType::List(item.clone()),
        DataType::LargeList(item.clone()),
        DataType::ListView(item.clone()),
        DataType::LargeListView(item),
    ] {
        arrays.push(arrow::compute::cast(&lists, &kind).unwrap());
    }
    for length in [0, 2] {
        let mut builder =
            arrow::array::FixedSizeListBuilder::new(arrow::array::Int32Builder::new(), length);
        for valid in [true, false, true] {
            for _ in 0..length {
                builder.values().append_value(7);
            }
            builder.append(valid);
        }
        arrays.push(Arc::new(builder.finish()));
    }
    let mut maps = arrow::array::MapBuilder::new(
        None,
        arrow::array::StringBuilder::new(),
        arrow::array::Int32Builder::new(),
    );
    maps.keys().append_value("key");
    maps.values().append_value(7);
    maps.append(true).unwrap();
    maps.append(false).unwrap();
    maps.append(true).unwrap();
    arrays.push(Arc::new(maps.finish()));
    for (index, array) in arrays.into_iter().enumerate() {
        let field = Field::new("value", array.data_type().clone(), true).with_metadata(
            std::collections::HashMap::from([("generated".into(), index.to_string())]),
        );
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![array]).unwrap();
        roundtrip(&batch);
    }
    for key in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
    ] {
        let array = arrow::compute::cast(
            &strings,
            &DataType::Dictionary(Box::new(key), Box::new(DataType::Utf8)),
        )
        .unwrap();
        roundtrip(&RecordBatch::try_from_iter([("value", array)]).unwrap());
    }
    let scalars = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("integer", DataType::Int64, true),
            Field::new("text", DataType::Utf8, true),
        ])),
        vec![integers, Arc::new(strings)],
    )
    .unwrap();
    roundtrip(&scalars);
    let zero = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        Vec::new(),
        &arrow::record_batch::RecordBatchOptions::new().with_row_count(Some(3)),
    )
    .unwrap();
    for format in [Format::Parquet, Format::Csv] {
        let mut file = tempfile::tempfile().unwrap();
        let error = Writer::new(file.try_clone().unwrap(), zero.schema(), format)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("at least one selected column"), "{error}");
        assert_eq!(file.seek(SeekFrom::End(0)).unwrap(), 0);
    }
    let json: serde_json::Value =
        serde_json::from_slice(&bytes(write(&zero, Format::Json))).unwrap();
    assert_eq!(json, serde_json::json!([{}, {}, {}]));
}

/// An exported Parquet result carries zstd-compressed columns.
#[test]
fn export_parquet_is_compressed() {
    let schema = Arc::new(Schema::new(vec![Field::new("value", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(StringArray::from_iter_values(
            (0..4096).map(|index| format!("{}-{index:04}", "repeated".repeat(32))),
        ))],
    )
    .unwrap();
    let mut file = tempfile::tempfile().unwrap();
    let mut writer = Writer::new(file.try_clone().unwrap(), schema, Format::Parquet).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let _ = file.seek(SeekFrom::Start(0)).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).unwrap();
    let column = reader.metadata().row_group(0).column(0);
    // reason: a Parquet file names its codec, not the level it was written at.
    assert!(matches!(column.compression(), parquet::basic::Compression::ZSTD(_)));
    assert!(column.compressed_size() < column.uncompressed_size());
}

#[test]
fn export_nested_fixed_arrays_round_trip() {
    use arrow::buffer::NullBuffer;

    // reason: a U256 field under a nullable variant struct, the shape pyarrow 25 cannot read.
    let item = Arc::new(Field::new("item", DataType::UInt64, true));
    let fee = FixedSizeListArray::try_new(
        Arc::clone(&item),
        4,
        Arc::new(UInt64Array::from_iter_values(0..12)),
        Some(NullBuffer::from(vec![true, false, true])),
    )
    .unwrap();
    let fields = vec![Field::new("fee", fee.data_type().clone(), true)];
    let variant = StructArray::try_new(
        fields.into(),
        vec![Arc::new(fee)],
        Some(NullBuffer::from(vec![true, false, true])),
    )
    .unwrap();
    let schema =
        Arc::new(Schema::new(vec![Field::new("value", variant.data_type().clone(), true)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(variant)]).unwrap();
    let mut file = tempfile::tempfile().unwrap();
    let mut writer =
        Writer::new(file.try_clone().unwrap(), Arc::clone(&schema), Format::Parquet).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let _ = file.seek(SeekFrom::Start(0)).unwrap();
    let read = ParquetRecordBatchReaderBuilder::try_new(file)
        .unwrap()
        .build()
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(concat_batches(&schema, &read).unwrap(), batch);
}
