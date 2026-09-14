#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

mod counts;

use crate::payload_cases::{self, BATCHES, BYTE_WIDTHS, MAP_WIDTHS};
use crate::support::schema::schema;

use crate::support::decode;

use arrow::array::{
    Array as _, ArrayRef, BinaryArray, BooleanArray, Decimal256Array, FixedSizeBinaryArray,
    ListArray, NullArray, StringArray, StructArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow::compute::cast;
use arrow::datatypes::{Field, i256};
use frame_decode::storage::StorageHasher;
use parity_scale_codec::Encode;
use scale_info::TypeInfo;

use shukuzo_core::decode::{DecodeError, program::Program};
use shukuzo_core::encode::EncodeError;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::{SchemaError, view};
use shukuzo_core::storage::StorageError;
use shukuzo_core::{encode, storage};
use std::sync::Arc;

fn replace(array: &ArrayRef, index: usize, value: ArrayRef) -> ArrayRef {
    let array = array.as_any().downcast_ref::<StructArray>().unwrap();
    let mut columns = array.columns().to_vec();
    columns[index] = value;
    Arc::new(StructArray::new(array.fields().clone(), columns, array.nulls().cloned()))
}

#[derive(Encode, TypeInfo)]
enum Branch {
    #[expect(dead_code, reason = "only the declaration is mapped")]
    End,
    More(u8),
}

#[derive(Encode, TypeInfo)]
struct Views {
    text: String,
    lists: Vec<Vec<u8>>,
    fixed: [Vec<u8>; 2],
}

#[test]
fn encoding_list_lengths_match_codec_for_fixed_and_variable_items() {
    let cases = [
        (schema::<Vec<(u32, [u16; 2])>>(), vec![(7_u32, [11_u16, 13]), (17, [19, 23])].encode()),
        (
            schema::<Vec<(u32, Option<u64>)>>(),
            vec![(7_u32, Some(11_u64)), (13, None), (17, Some(19))].encode(),
        ),
        (schema::<Vec<(u32, Option<u64>)>>(), vec![(7_u32, Some(11_u64)), (13, Some(17))].encode()),
        (schema::<Vec<(u32, u128)>>(), vec![(7_u32, 11_u128), (13, u128::MAX)].encode()),
        (schema::<Vec<(u32, ())>>(), vec![(7_u32, ()), (11, ())].encode()),
        (
            schema::<Vec<(u32, Vec<u64>)>>(),
            vec![(7_u32, Vec::<u64>::new()), (11, vec![13, 17])].encode(),
        ),
    ];
    for (schema, bytes) in cases {
        let column = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
        let encode = encode::rows(&schema, 0, column.value().as_ref()).unwrap();
        assert_eq!(encode.row(0).unwrap(), bytes);
    }
}

#[test]
fn varying_byte_string_payloads_match_arrow_and_scale() {
    payloads(&BYTE_WIDTHS, payload_cases::bytes, payload_cases::binary_column);
}

#[test]
fn varying_map_payloads_match_arrow_and_scale() {
    payloads(&MAP_WIDTHS, payload_cases::map, payload_cases::map_column);
}

fn payloads<T: Encode + TypeInfo + 'static>(
    widths: &[usize],
    value: impl Fn(usize, usize) -> T,
    column: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let schema = schema::<T>();
    let program = Program::new(&schema, 0).unwrap();
    let field = &schema.columns()[0].1;
    for &width in widths {
        for count in BATCHES {
            let values: Vec<_> = (0..count).map(|row| value(row, width)).collect();
            let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
            let mut inputs: Vec<_> = encoded.iter().map(Vec::as_slice).collect();
            let mut charge = Charge::default();
            let decoded = program
                .decoder(count, encoded.iter().map(Vec::len).sum(), &mut charge)
                .unwrap()
                .extend(&mut inputs, &mut charge)
                .unwrap()
                .finish(&mut charge)
                .unwrap();
            assert_eq!(
                decoded.value().as_ref(),
                column(&values, field).as_ref(),
                "{width}, {count}"
            );
            let bound = encode::rows(&schema, 0, decoded.value().as_ref()).unwrap();
            let rows: Vec<_> = (0..count).map(|index| bound.row(index).unwrap()).collect();
            assert_eq!(rows, encoded, "{width}, {count}");
        }
    }
}

#[derive(Clone, Encode, TypeInfo)]
struct FixedRow {
    head: u8,
    pairs: [(u32, u16); 2],
    bytes: [u8; 3],
    tail: i64,
}

#[derive(Encode, TypeInfo)]
enum Columns {
    Empty,
    Fixed { number: u32, rows: Vec<FixedRow> },
    Values(Vec<Vec<Option<u64>>>),
    Scalar(u32),
}

#[test]
fn encoding_programs_preserve_sliced_columns() {
    fn compare<T: Encode + TypeInfo + 'static>(values: Vec<T>) {
        let schema = schema::<T>();
        let encoded = values.iter().map(Encode::encode).collect::<Vec<_>>();
        let mut inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
        let program = Program::new(&schema, 0).unwrap();
        let mut charge = Charge::default();
        let column = program
            .decoder(inputs.len(), encoded.iter().map(Vec::len).sum(), &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap();
        assert!(inputs.iter().all(|input| input.is_empty()));
        for start in 0..=encoded.len() {
            for count in 0..=encoded.len() - start {
                let values = column.value().slice(start, count);
                let encode = encode::rows(&schema, 0, values.as_ref()).unwrap();
                for (index, bytes) in encoded[start..start + count].iter().enumerate() {
                    assert_eq!(encode.row(index).unwrap(), *bytes);
                }
            }
        }
    }
    let first = FixedRow { head: 7, pairs: [(11, 13), (17, 19)], bytes: [23, 29, 31], tail: -37 };
    let second = FixedRow { head: 41, pairs: [(43, 47), (53, 59)], bytes: [61, 67, 71], tail: 73 };
    compare(vec![vec![first.clone()], Vec::new(), vec![second.clone(), first.clone()]]);
    compare(vec![[first.clone(), second.clone()], [second.clone(), first.clone()]]);
    compare(vec![
        Some([first.clone(), second.clone()]),
        None,
        Some([second.clone(), first.clone()]),
    ]);
    compare(vec![
        Columns::Empty,
        Columns::Fixed { number: 79, rows: vec![first, second] },
        Columns::Values(vec![vec![Some(83), None], vec![], vec![Some(89)]]),
        Columns::Scalar(97),
    ]);
}

#[test]
fn encoding_fixed_items_refuses_values_in_row_order() {
    let schema = schema::<Vec<(u128, char)>>();
    let encoded = vec![(7_u128, u32::from('a')), (11, u32::from('b'))].encode();
    let column = decode::column(&schema, 0, &mut encoded.as_slice()).unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let entries = list.values().as_any().downcast_ref::<StructArray>().unwrap();
    let arrow::datatypes::DataType::List(field) = list.data_type() else {
        panic!("a list of pairs")
    };
    for (numbers, characters, index, reason) in [
        (
            vec![i256::from_i128(7), i256::from_parts(0, 1)],
            vec!["ab", "b"],
            1,
            "multiple char scalars",
        ),
        (vec![i256::from_i128(7), i256::from_parts(0, 1)], vec!["a", "b"], 0, "u128 range"),
        (vec![i256::from_i128(7), i256::from_i128(11)], vec!["a", ""], 1, "empty char"),
    ] {
        let ty: u32 = entries.fields()[index].metadata()["scale_type"].parse().unwrap();
        let numbers = Decimal256Array::from(numbers).with_precision_and_scale(39, 0).unwrap();
        let values = StructArray::new(
            entries.fields().clone(),
            vec![Arc::new(numbers), Arc::new(StringArray::from(characters))],
            None,
        );
        let list =
            ListArray::new(Arc::clone(field), list.offsets().clone(), Arc::new(values), None);
        let encode = encode::rows(&schema, 0, &list).unwrap();
        let error = encode.row(0).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        match reason {
            "multiple char scalars" | "empty char" => {
                assert!(matches!(error, EncodeError::InvalidChar { ty: actual } if actual == ty))
            }
            "u128 range" => {
                assert!(matches!(error, EncodeError::InvalidInteger { ty: actual } if actual == ty))
            }
            _ => unreachable!("a listed reason"),
        }
    }
}

#[test]
fn encoding_zero_byte_items_refuses_false_units() {
    let schema = schema::<Vec<()>>();
    let encoded = vec![(), ()].encode();
    let column = decode::column(&schema, 0, &mut encoded.as_slice()).unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let arrow::datatypes::DataType::List(field) = list.data_type() else {
        panic!("a list of units")
    };
    let values = Arc::new(BooleanArray::from(vec![true, false]));
    let list = ListArray::new(Arc::clone(field), list.offsets().clone(), values, None);
    let encode = encode::rows(&schema, 0, &list).unwrap();
    let error = encode.row(0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, EncodeError::InvalidUnit { ty } if ty == field.metadata()["scale_type"].parse::<u32>().unwrap())
    );
}

#[test]
fn encoding_fixed_columns_checks_nulls_in_the_selected_rows() {
    let schema = schema::<Vec<(u32, u64)>>();
    let encoded = [
        Vec::<(u32, u64)>::new().encode(),
        vec![(7_u32, 11_u64)].encode(),
        vec![(13_u32, 17_u64)].encode(),
    ];
    let program = Program::new(&schema, 0).unwrap();
    let mut inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut charge = Charge::default();
    let column = program
        .decoder(3, 0, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let entries = list.values().as_any().downcast_ref::<StructArray>().unwrap();
    let arrow::datatypes::DataType::List(field) = list.data_type() else {
        panic!("a list of pairs")
    };
    let values = StructArray::new(
        entries.fields().clone(),
        vec![Arc::new(UInt32Array::from(vec![None, Some(13)])), Arc::clone(entries.column(1))],
        None,
    );
    let values = ListArray::new(Arc::clone(field), list.offsets().clone(), Arc::new(values), None);
    let encode = encode::rows(&schema, 0, &values).unwrap();
    assert_eq!(encode.row(0).unwrap(), encoded[0]);
    assert_eq!(encode.row(2).unwrap(), encoded[2]);
    let error = encode.row(1).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, EncodeError::UnexpectedNull { ty } if ty == entries.fields()[0].metadata()["scale_type"].parse::<u32>().unwrap())
    );

    let values = StructArray::new(
        entries.fields().clone(),
        vec![
            Arc::new(UInt32Array::from(vec![Some(7), None])),
            Arc::new(UInt64Array::from(vec![None, Some(17)])),
        ],
        None,
    );
    let values = ListArray::new(
        Arc::clone(field),
        arrow::buffer::OffsetBuffer::from_lengths([2]),
        Arc::new(values),
        None,
    );
    let encode = encode::rows(&schema, 0, &values).unwrap();
    let error = encode.row(0).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert!(
        matches!(error, EncodeError::UnexpectedNull { ty } if ty == entries.fields()[1].metadata()["scale_type"].parse::<u32>().unwrap())
    );
}

#[test]
fn encoding_zero_length_arrays_refuses_nonempty_values() {
    for schema in [
        schema::<[u8; 0]>(),
        schema::<([u8; 0], u32)>(),
        schema::<[u16; 0]>(),
        schema::<([u16; 0], u32)>(),
    ] {
        let root = &schema.columns()[0].1;
        let fields = if let arrow::datatypes::DataType::Struct(fields) = root.data_type() {
            Some(fields)
        } else {
            None
        };
        let field = match fields {
            Some(fields) => &fields[0],
            None => root,
        };
        let invalid: ArrayRef = if let arrow::datatypes::DataType::List(item) = field.data_type() {
            Arc::new(ListArray::new(
                Arc::clone(item),
                arrow::buffer::OffsetBuffer::from_lengths([1]),
                Arc::new(UInt16Array::from(vec![7])),
                None,
            ))
        } else {
            assert_eq!(field.data_type(), &arrow::datatypes::DataType::Binary);
            Arc::new(BinaryArray::from(vec![&[7_u8][..]]))
        };
        let value: ArrayRef = match fields {
            Some(fields) => Arc::new(StructArray::new(
                fields.clone(),
                vec![invalid, Arc::new(UInt32Array::from(vec![11]))],
                None,
            )),
            None => invalid,
        };
        let encode = encode::rows(&schema, 0, value.as_ref()).unwrap();
        let error = encode.row(0).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(
            matches!(error, EncodeError::LengthMismatch { ty } if ty == field.metadata()["scale_type"].parse::<u32>().unwrap())
        );
    }
}

#[test]
fn empty_array_binding_preserves_nulls_and_unused_child_values() {
    let schema = schema::<[u32; 0]>();
    let arrow::datatypes::DataType::List(item) = schema.columns()[0].1.data_type() else {
        panic!("empty arrays use list offsets");
    };
    let array = ListArray::new(
        Arc::clone(item),
        arrow::buffer::OffsetBuffer::new(vec![1, 1, 1, 1].into()),
        Arc::new(UInt32Array::from(vec![7])),
        Some(arrow::buffer::NullBuffer::from(vec![true, false, true])),
    );
    let encode = encode::rows(&schema, 0, &array).unwrap();
    assert_eq!(encode.row(0).unwrap(), [0_u32; 0].encode());
    assert_eq!(encode.row(2).unwrap(), [0_u32; 0].encode());
    let _ = encode.row(1).unwrap_err();
    let _ = encode.row(3).unwrap_err();
    let array = array.slice(1, 2);
    let encode = encode::rows(&schema, 0, &array).unwrap();
    let _ = encode.row(0).unwrap_err();
    assert_eq!(encode.row(1).unwrap(), [0_u32; 0].encode());
    let _ = encode.row(2).unwrap_err();
}

#[test]
fn arrow_values_encode_without_traps() {
    let views = schema::<Views>();
    let bytes = Views {
        text: "\u{1f980}".into(),
        lists: vec![vec![], vec![1, 2]],
        fixed: [vec![3], vec![]],
    }
    .encode();
    let original = decode::column(&views, 0, &mut bytes.as_slice()).unwrap();
    let field = view(&views.columns()[0].1);
    let value = cast(original.value(), field.data_type()).unwrap();
    assert_eq!(encode::rows(&views, 0, value.as_ref()).unwrap().row(0).unwrap(), bytes);
    let value = value.as_any().downcast_ref::<StructArray>().unwrap();
    let text = value.fields()[0].as_ref();
    for field in
        [text.clone().with_name("other"), text.clone().with_nullable(!text.is_nullable()), {
            let mut metadata = text.metadata().clone();
            let _ = metadata.insert("other".into(), "metadata".into());
            text.clone().with_metadata(metadata)
        }]
    {
        let mut fields = value.fields().to_vec();
        fields[0] = Arc::new(field);
        let invalid = StructArray::new(fields.into(), value.columns().to_vec(), None);
        let _ = encode::rows(&views, 0, &invalid).and_then(|encode| encode.row(0)).unwrap_err();
    }
    let original = original.value().as_any().downcast_ref::<StructArray>().unwrap();
    let mut fields = value.fields().to_vec();
    let mut columns = value.columns().to_vec();
    fields[0] = Arc::clone(&original.fields()[0]);
    columns[0] = Arc::clone(original.column(0));
    let mixed = StructArray::new(fields.into(), columns, None);
    let _ = encode::rows(&views, 0, &mixed).and_then(|encode| encode.row(0)).unwrap_err();
    let boolean = schema::<bool>();
    let ty = boolean.columns()[0].0;
    let invalid: [(ArrayRef, EncodeError); 3] = [
        (Arc::new(BooleanArray::from(Vec::<bool>::new())), EncodeError::MissingRow { ty }),
        (Arc::new(UInt8Array::from(vec![1])), EncodeError::ShapeMismatch { ty }),
        (Arc::new(BooleanArray::from(vec![None])), EncodeError::UnexpectedNull { ty }),
    ];
    for (value, expected) in invalid {
        let actual =
            encode::rows(&boolean, 0, value.as_ref()).and_then(|encode| encode.row(0)).unwrap_err();
        assert!(matches!((expected, actual),
            (EncodeError::MissingRow { ty: left }, EncodeError::MissingRow { ty: right })
            | (EncodeError::ShapeMismatch { ty: left }, EncodeError::ShapeMismatch { ty: right })
            | (EncodeError::UnexpectedNull { ty: left }, EncodeError::UnexpectedNull { ty: right }) if left == right));
    }
    let value = BooleanArray::from(vec![true]);
    assert_eq!(encode::rows(&boolean, 0, &value).unwrap().row(0).unwrap(), [1]);
    assert!(matches!(
        encode::rows(&boolean, 1, &value).and_then(|encode| encode.row(0)),
        Err(EncodeError::InvalidSchema(SchemaError::UnknownColumn))
    ));

    let character = schema::<char>();
    for text in ["", "ab"] {
        assert!(matches!(
            encode::rows(&character, 0, &StringArray::from(vec![text]))
                .and_then(|encode| encode.row(0)),
            Err(EncodeError::InvalidChar { .. })
        ));
    }
    assert_eq!(
        encode::rows(&character, 0, &StringArray::from(vec!["\u{1f980}"])).unwrap().row(0).unwrap(),
        ('\u{1f980}' as u32).encode()
    );
    for (schema, values) in [
        (schema::<u128>(), vec![i256::MINUS_ONE, i256::from_parts(0, 1)]),
        (schema::<i128>(), vec![i256::from_parts(0, 1), i256::from_parts(0, -2)]),
    ] {
        let ty = schema.columns()[0].0;
        for value in values {
            let value = Decimal256Array::from(vec![value]).with_precision_and_scale(39, 0).unwrap();
            assert!(
                matches!(encode::rows(&schema, 0, &value).and_then(|encode| encode.row(0)), Err(EncodeError::InvalidInteger { ty: actual }) if actual == ty)
            );
        }
    }
    for schema in [schema::<()>(), schema::<[u8; 0]>()] {
        let value: ArrayRef =
            if schema.columns()[0].1.data_type() == &arrow::datatypes::DataType::Boolean {
                Arc::new(BooleanArray::from(vec![false]))
            } else {
                Arc::new(BinaryArray::from(vec![&[1][..]]))
            };
        assert!(matches!(
            encode::rows(&schema, 0, value.as_ref()).and_then(|encode| encode.row(0)),
            Err(EncodeError::InvalidUnit { .. } | EncodeError::LengthMismatch { .. })
        ));
    }

    let branch = schema::<Branch>();

    let original = decode::column(&branch, 0, &mut Branch::More(7).encode().as_slice()).unwrap();
    let value = replace(original.value(), 0, Arc::new(UInt8Array::from(vec![2])));
    assert!(matches!(
        encode::rows(&branch, 0, value.as_ref()).and_then(|encode| encode.row(0)),
        Err(EncodeError::UnknownVariant { .. })
    ));
    let root = original.value().as_any().downcast_ref::<StructArray>().unwrap();
    let variants = replace(root.column(1), 0, Arc::new(BooleanArray::from(vec![Some(true)])));
    let value = replace(original.value(), 1, variants);
    assert!(matches!(
        encode::rows(&branch, 0, value.as_ref()).and_then(|encode| encode.row(0)),
        Err(EncodeError::InvalidPayload { .. })
    ));
    let value = BooleanArray::from(vec![true]);
    for hasher in
        [StorageHasher::Identity, StorageHasher::Twox64Concat, StorageHasher::Blake2_128Concat]
    {
        let expected = match hasher {
            StorageHasher::Identity => vec![1],
            StorageHasher::Twox64Concat => {
                [sp_crypto_hashing::twox_64(&[1]).as_slice(), &[1]].concat()
            }
            StorageHasher::Blake2_128Concat => {
                [sp_crypto_hashing::blake2_128(&[1]).as_slice(), &[1]].concat()
            }
            StorageHasher::Blake2_128
            | StorageHasher::Blake2_256
            | StorageHasher::Twox128
            | StorageHasher::Twox256 => unreachable!(),
        };
        assert_eq!(storage::key(hasher, &boolean, 0, &value).unwrap().row(0).unwrap(), expected);
    }
    let other = UInt8Array::from(vec![1]);
    let refused = storage::key(StorageHasher::Identity, &boolean, 0, &other).map(drop);
    assert!(
        matches!(refused, Err(StorageError::InvalidValue(EncodeError::ShapeMismatch { .. }))),
        "{refused:?}"
    );
    for hasher in [
        StorageHasher::Blake2_128,
        StorageHasher::Blake2_256,
        StorageHasher::Twox128,
        StorageHasher::Twox256,
    ] {
        let expected = vec![7; hasher.len_excluding_key()];
        let hash =
            FixedSizeBinaryArray::try_from_iter(core::iter::once(expected.as_slice())).unwrap();
        assert_eq!(storage::key(hasher, &boolean, 0, &hash).unwrap().row(0).unwrap(), expected);
        assert!(matches!(
            storage::key(hasher, &boolean, 0, &value).and_then(|encode| encode.row(0)),
            Err(StorageError::MissingHash)
        ));
        assert!(matches!(
            storage::key(hasher, &boolean, 1, &hash).and_then(|encode| encode.row(0)),
            Err(StorageError::MissingHash)
        ));
    }
}

#[derive(Encode, TypeInfo)]
enum Void {}

#[derive(Encode, TypeInfo)]
struct Maybe(Option<Void>);

#[derive(Encode, TypeInfo)]
struct Wrapped(Void);

#[test]
fn encoding_options_of_uninhabited_types_preserves_none() {
    for (schema, bytes) in [
        (schema::<Option<Void>>(), None::<Void>.encode()),
        (schema::<Maybe>(), Maybe(None).encode()),
        (schema::<Option<Wrapped>>(), None::<Wrapped>.encode()),
    ] {
        let decoded = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
        assert_eq!(decoded.value().data_type(), &arrow::datatypes::DataType::Null);
        let supplied: ArrayRef = Arc::new(NullArray::new(1));
        for value in [decoded.value(), &supplied] {
            assert_eq!(encode::rows(&schema, 0, value.as_ref()).unwrap().row(0).unwrap(), bytes);
        }
        for invalid in [&[1][..], &[1, 0], &[2]] {
            assert!(matches!(
                decode::column(&schema, 0, &mut &*invalid),
                Err(DecodeError::UnknownVariant { .. }
                    | DecodeError::UnexpectedEnd
                    | DecodeError::Decode(_))
            ));
        }
    }
}

#[test]
fn encoding_options_of_uninhabited_types_preserves_nested_tags() {
    let optional = schema::<Option<Option<Void>>>();
    for bytes in [None::<Option<Void>>.encode(), Some(None::<Void>).encode()] {
        let decoded = decode::column(&optional, 0, &mut bytes.as_slice()).unwrap();
        assert_eq!(
            encode::rows(&optional, 0, decoded.value().as_ref()).unwrap().row(0).unwrap(),
            bytes
        );
    }
    let schema = schema::<Void>();
    let invalid = NullArray::new(1);
    assert!(matches!(
        encode::rows(&schema, 0, &invalid).and_then(|encode| encode.row(0)),
        Err(error) if error.kind() == ErrorKind::Source
    ));
}

#[test]
fn encoding_options_of_uninhabited_types_preserves_tuple_shape() {
    let schema = schema::<Option<(Void,)>>();
    let bytes = None::<(Void,)>.encode();
    let decoded = decode::column(&schema, 0, &mut bytes.as_slice()).unwrap();
    let arrow::datatypes::DataType::Struct(fields) = schema.columns()[0].1.data_type() else {
        panic!("a tuple keeps its fields")
    };
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].data_type(), &arrow::datatypes::DataType::Null);
    let supplied = arrow::array::new_null_array(schema.columns()[0].1.data_type(), 1);
    for value in [decoded.value(), &supplied] {
        assert_eq!(encode::rows(&schema, 0, value.as_ref()).unwrap().row(0).unwrap(), bytes);
    }
}
