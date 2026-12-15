#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use std::sync::Arc;

use arrow::array::{
    Array as _, ArrayRef, BinaryViewArray, BooleanArray, Decimal256Array, ListArray, NullArray,
    StringArray, StringViewArray, StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow::datatypes::{DataType, Field, i256};
use frame_decode::storage::StorageHasher;
use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::storage;

use crate::payload_cases;
use crate::support::{decode, schema};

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
fn varying_map_payloads_match_arrow_and_scale() {
    payloads(&payload_cases::BYTE_WIDTHS, payload_cases::bytes, payload_cases::binary_column);
    payloads(&payload_cases::MAP_WIDTHS, payload_cases::map, payload_cases::map_column);
}

fn payloads<T: Encode + TypeInfo + 'static>(
    widths: &[usize],
    value: impl Fn(usize, usize) -> T,
    column: impl Fn(&[T], &Field) -> ArrayRef,
) {
    let declared = schema::schema::<T>();
    let program = declared.program();
    let values: Vec<_> = widths
        .iter()
        .zip(payload_cases::BATCHES)
        .map(|(&width, count)| value(count - 1, width))
        .collect();
    let encoded: Vec<_> = values.iter().map(Encode::encode).collect();
    let mut inputs: Vec<_> = encoded.iter().map(Vec::as_slice).collect();
    let mut charge = Charge::default();
    let decoded = program
        .decoder(inputs.len(), &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert!(inputs.iter().all(|input| input.is_empty()));
    assert_eq!(decoded.value().as_ref(), column(&values, &declared.field).as_ref());
    for (index, bytes) in encoded.iter().enumerate() {
        assert_eq!(declared.encode(decoded.value().as_ref(), index).unwrap(), Some(bytes.clone()));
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

fn compare<T: Encode + TypeInfo + 'static>(values: Vec<T>) {
    let declared = schema::schema::<T>();
    let encoded = values.iter().map(Encode::encode).collect::<Vec<_>>();
    let mut inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let program = declared.program();
    let mut charge = Charge::default();
    let column = program
        .decoder(inputs.len(), &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    assert!(inputs.iter().all(|input| input.is_empty()));
    for start in 0..=encoded.len() {
        for count in 0..=encoded.len() - start {
            let values = column.value().slice(start, count);
            for (index, bytes) in encoded[start..start + count].iter().enumerate() {
                assert_eq!(declared.encode(values.as_ref(), index).unwrap(), Some(bytes.clone()));
            }
            assert!(matches!(
                declared.encode(values.as_ref(), count),
                Err(AlignmentError::OutsideDomain)
            ));
        }
    }
}

#[test]
fn encoding_programs_preserve_sliced_columns() {
    compare(vec![
        vec![vec![[1_u16, 2], [3, 4]], vec![]],
        Vec::new(),
        vec![vec![[5, 6]], vec![[7, 8], [9, 10]]],
    ]);
    compare(vec![vec![], vec![(7_u32, [11_u16, 13]), (17, [19, 23])]]);
    compare(vec![
        vec![(7_u32, Some(11_u64)), (13, None), (17, Some(19))],
        vec![(7, Some(11)), (13, Some(17))],
    ]);
    compare(vec![vec![], vec![(7_u32, 11_u128), (13, u128::MAX)]]);
    compare(vec![vec![], vec![(7_u32, ()), (11, ())]]);
    compare(vec![vec![], vec![(7_u32, Vec::<u64>::new()), (11, vec![13, 17])]]);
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
    let declared = schema::schema::<Vec<(u128, char)>>();
    let encoded = vec![(7_u128, u32::from('a')), (11, u32::from('b'))].encode();
    let column = decode::column(&declared, &mut encoded.as_slice()).unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let entries = list.values().as_any().downcast_ref::<StructArray>().unwrap();
    let DataType::List(field) = list.data_type() else { panic!("a list of pairs") };
    for (numbers, characters) in [
        (vec![i256::from_i128(7), i256::from_parts(0, 1)], vec!["ab", "b"]),
        (vec![i256::from_i128(7), i256::from_parts(0, 1)], vec!["a", "b"]),
        (vec![i256::from_i128(7), i256::from_i128(11)], vec!["a", ""]),
    ] {
        let numbers = Decimal256Array::from(numbers).with_precision_and_scale(39, 0).unwrap();
        let values = StructArray::new(
            entries.fields().clone(),
            vec![Arc::new(numbers), Arc::new(StringViewArray::from(characters))],
            None,
        );
        let list =
            ListArray::new(Arc::clone(field), list.offsets().clone(), Arc::new(values), None);
        assert_eq!(declared.encode(&list, 0).unwrap(), None);
    }
}

#[test]
fn encoding_zero_byte_items_refuses_false_units() {
    let declared = schema::schema::<Vec<()>>();
    let encoded = vec![(), ()].encode();
    let column = decode::column(&declared, &mut encoded.as_slice()).unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let DataType::List(field) = list.data_type() else { panic!("a list of units") };
    let values = Arc::new(BooleanArray::from(vec![true, false]));
    let list = ListArray::new(Arc::clone(field), list.offsets().clone(), values, None);
    assert_eq!(declared.encode(&list, 0).unwrap(), None);
}

#[test]
fn encoding_fixed_columns_checks_nulls_in_the_selected_rows() {
    let declared = schema::schema::<Vec<(u32, u64)>>();
    let encoded = [
        Vec::<(u32, u64)>::new().encode(),
        vec![(7_u32, 11_u64)].encode(),
        vec![(13_u32, 17_u64)].encode(),
    ];
    let program = declared.program();
    let mut inputs = encoded.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut charge = Charge::default();
    let column = program
        .decoder(3, &mut charge)
        .unwrap()
        .extend(&mut inputs, &mut charge)
        .unwrap()
        .finish(&mut charge)
        .unwrap();
    let list = column.value().as_any().downcast_ref::<ListArray>().unwrap();
    let entries = list.values().as_any().downcast_ref::<StructArray>().unwrap();
    let DataType::List(field) = list.data_type() else { panic!("a list of pairs") };
    let values = StructArray::new(
        entries.fields().clone(),
        vec![Arc::new(UInt32Array::from(vec![None, Some(13)])), Arc::clone(entries.column(1))],
        None,
    );
    let values = ListArray::new(Arc::clone(field), list.offsets().clone(), Arc::new(values), None);
    assert_eq!(declared.encode(&values, 0).unwrap(), Some(encoded[0].clone()));
    assert_eq!(declared.encode(&values, 2).unwrap(), Some(encoded[2].clone()));
    assert_eq!(declared.encode(&values, 1).unwrap(), None);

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
    assert_eq!(declared.encode(&values, 0).unwrap(), None);
}

#[test]
fn encoding_zero_length_arrays_refuses_nonempty_values() {
    for declared in [
        schema::schema::<[u8; 0]>(),
        schema::schema::<([u8; 0], u32)>(),
        schema::schema::<[u16; 0]>(),
        schema::schema::<([u16; 0], u32)>(),
    ] {
        let root = &declared.field;
        let fields =
            if let DataType::Struct(fields) = root.data_type() { Some(fields) } else { None };
        let field = match fields {
            Some(fields) => &fields[0],
            None => root,
        };
        let invalid: ArrayRef = if let DataType::List(item) = field.data_type() {
            Arc::new(ListArray::new(
                Arc::clone(item),
                arrow::buffer::OffsetBuffer::from_lengths([1]),
                Arc::new(UInt16Array::from(vec![7])),
                None,
            ))
        } else {
            assert_eq!(field.data_type(), &DataType::BinaryView);
            Arc::new(BinaryViewArray::from(vec![&[7_u8][..]]))
        };
        let value: ArrayRef = match fields {
            Some(fields) => Arc::new(StructArray::new(
                fields.clone(),
                vec![invalid, Arc::new(UInt32Array::from(vec![11]))],
                None,
            )),
            None => invalid,
        };
        assert_eq!(declared.encode(value.as_ref(), 0).unwrap(), None);
    }

    let declared = schema::schema::<[u32; 0]>();
    let DataType::List(item) = declared.field.data_type() else {
        panic!("empty arrays use list offsets");
    };
    let array = ListArray::new(
        Arc::clone(item),
        arrow::buffer::OffsetBuffer::new(vec![1, 1, 1, 1].into()),
        Arc::new(UInt32Array::from(vec![7])),
        Some(arrow::buffer::NullBuffer::from(vec![true, false, true])),
    );
    for array in [array.slice(0, 3), array.slice(1, 2)] {
        for row in 0..array.len() {
            if array.is_null(row) {
                assert_eq!(declared.encode(&array, row).unwrap(), None);
            } else {
                assert_eq!(declared.encode(&array, row).unwrap(), Some([0_u32; 0].encode()));
            }
        }
        assert!(matches!(declared.encode(&array, array.len()), Err(AlignmentError::OutsideDomain)));
    }
}

#[test]
fn arrow_values_encode_without_traps() {
    let views = schema::schema::<Views>();
    let bytes = Views {
        text: "\u{1f980}".into(),
        lists: vec![vec![], vec![1, 2]],
        fixed: [vec![3], vec![]],
    }
    .encode();
    let original = decode::column(&views, &mut bytes.as_slice()).unwrap();
    assert_eq!(views.encode(original.value().as_ref(), 0).unwrap(), Some(bytes));

    let boolean = schema::schema::<bool>();
    assert!(matches!(
        boolean.encode(&BooleanArray::from(Vec::<bool>::new()), 0),
        Err(AlignmentError::OutsideDomain)
    ));
    assert_eq!(boolean.encode(&UInt8Array::from(vec![1]), 0).unwrap(), None);
    assert_eq!(boolean.encode(&BooleanArray::from(vec![None]), 0).unwrap(), None);
    assert_eq!(boolean.encode(&BooleanArray::from(vec![true]), 0).unwrap(), Some(vec![1]));

    let character = schema::schema::<char>();
    for text in ["", "ab"] {
        assert_eq!(character.encode(&StringArray::from(vec![text]), 0).unwrap(), None);
    }
    assert_eq!(
        character.encode(&StringArray::from(vec!["\u{1f980}"]), 0).unwrap(),
        Some(('\u{1f980}' as u32).encode())
    );
    for (declared, values) in [
        (schema::schema::<u128>(), vec![i256::MINUS_ONE, i256::from_parts(0, 1)]),
        (schema::schema::<i128>(), vec![i256::from_parts(0, 1), i256::from_parts(0, -2)]),
    ] {
        for value in values {
            let value = Decimal256Array::from(vec![value]).with_precision_and_scale(39, 0).unwrap();
            assert_eq!(declared.encode(&value, 0).unwrap(), None);
        }
    }
    for declared in [schema::schema::<()>(), schema::schema::<[u8; 0]>()] {
        let value: ArrayRef = if declared.field.data_type() == &DataType::Boolean {
            Arc::new(BooleanArray::from(vec![false]))
        } else {
            Arc::new(BinaryViewArray::from(vec![&[1][..]]))
        };
        assert_eq!(declared.encode(value.as_ref(), 0).unwrap(), None);
    }

    let branch = schema::schema::<Branch>();
    let original = decode::column(&branch, &mut Branch::More(7).encode().as_slice()).unwrap();
    let unknown = replace(original.value(), 0, Arc::new(StringViewArray::from(vec!["Unknown"])));
    assert_eq!(branch.encode(unknown.as_ref(), 0).unwrap(), None);
    let mismatched = replace(original.value(), 0, Arc::new(StringViewArray::from(vec!["End"])));
    assert_eq!(branch.encode(mismatched.as_ref(), 0).unwrap(), None);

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
        let mut key = Vec::new();
        storage::append_reversible_key(hasher, &[1], &mut key).unwrap();
        assert_eq!(key, expected);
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
    for (declared, bytes, tuple) in [
        (schema::schema::<Option<(Void,)>>(), None::<(Void,)>.encode(), true),
        (schema::schema::<Option<Void>>(), None::<Void>.encode(), false),
        (schema::schema::<Maybe>(), Maybe(None).encode(), false),
        (schema::schema::<Option<Wrapped>>(), None::<Wrapped>.encode(), false),
    ] {
        let decoded = decode::column(&declared, &mut bytes.as_slice()).unwrap();
        let data_type = declared.field.data_type();
        let empty_enum =
            DataType::Struct(vec![Field::new("tag", DataType::Utf8View, false)].into());
        if tuple {
            let DataType::Struct(fields) = data_type else { panic!("tuple fields") };
            assert_eq!(fields.len(), 1);
            assert_eq!(fields[0].data_type(), &empty_enum);
        } else {
            assert_eq!(decoded.value().data_type(), &empty_enum);
        }
        let supplied = arrow::array::new_null_array(data_type, 1);
        for value in [decoded.value(), &supplied] {
            assert_eq!(declared.encode(value.as_ref(), 0).unwrap(), Some(bytes.clone()));
        }
        for invalid in [&[1][..], &[1, 0], &[2]] {
            assert!(matches!(
                decode::cause(&decode::column(&declared, &mut &*invalid).unwrap_err()),
                DecodeError::UnknownVariant { index: _ }
                    | DecodeError::UnexpectedEnd
                    | DecodeError::Decode(_)
            ));
        }
    }

    let optional = schema::schema::<Option<Option<Void>>>();
    for bytes in [None::<Option<Void>>.encode(), Some(None::<Void>).encode()] {
        let decoded = decode::column(&optional, &mut bytes.as_slice()).unwrap();
        assert_eq!(optional.encode(decoded.value().as_ref(), 0).unwrap(), Some(bytes));
    }
    let declared = schema::schema::<Void>();
    let invalid = NullArray::new(1);
    assert_eq!(declared.encode(&invalid, 0).unwrap(), None);
}
