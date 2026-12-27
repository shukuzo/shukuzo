//! A program decoding several values together writes the arrays, leaves the unconsumed bytes and
//! refuses as it does decoding each value alone. A batch that refuses one of its values consumes
//! its decoder: neither that batch's rows nor the rows appended before it can be read.

use arrow::array::{Array as _, ArrayRef, AsArray as _};
use arrow::datatypes::DataType;
use parity_scale_codec::{Compact, Encode};
use scale_info::interner::UntrackedSymbol;
use scale_info::{Path, PortableRegistry, PortableRegistryBuilder, Type, TypeDef, TypeDefArray};

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::decode::tests::{self, differential};
use crate::memory::MemoryError;

/// A column's arrays and each value's unconsumed byte count.
type Decoded = Result<(ArrayRef, Vec<usize>), DecodeError>;

/// `rows` appended one value at a time; `None` is a null row.
fn alone(program: &Program, rows: &[Option<&[u8]>]) -> Decoded {
    let mut decoder = program.decoder(rows.len());
    let mut rests = Vec::new();
    for row in rows {
        match row {
            Some(row) => {
                let (next, rest) = decoder.append(row)?;
                rests.push(rest.len());
                decoder = next;
            }
            None => decoder.append_null(),
        }
    }
    Ok((decoder.finish()?, rests))
}

/// `rows` decoded in batches of at most `size` values, each run of values between null rows cut
/// into such batches, after an empty batch, by a decoder sized for one row.
fn batched(program: &Program, rows: &[Option<&[u8]>], size: usize) -> Decoded {
    let mut decoder = program.decoder(1).extend(&mut [])?;
    let mut rests = Vec::new();
    for run in rows.chunk_by(|left, right| left.is_some() == right.is_some()) {
        for batch in run.chunks(size) {
            let mut inputs: Vec<&[u8]> = batch.iter().flatten().copied().collect();
            if inputs.is_empty() {
                for _ in batch {
                    decoder.append_null();
                }
            } else {
                decoder = decoder.extend(&mut inputs)?;
                rests.extend(inputs.iter().map(|rest| rest.len()));
            }
        }
    }
    Ok((decoder.finish()?, rests))
}

/// Decodes `rows` alone and in batches of one, two, three and all values: the same arrays and
/// unconsumed bytes where every value decodes, else every batching refuses as one of the refused
/// values refuses alone.
fn agree(program: &Program, rows: &[Option<&[u8]>], context: &str) {
    let expected = alone(program, rows);
    let refusals: Vec<DecodeError> = match &expected {
        Ok(_) => Vec::new(),
        Err(_) => {
            rows.iter().flatten().filter_map(|&row| alone(program, &[Some(row)]).err()).collect()
        }
    };
    assert_eq!(expected.is_err(), !refusals.is_empty(), "{context}");
    for size in [1, 2, 3, rows.len().max(1)] {
        match (&expected, batched(program, rows, size)) {
            (Ok(expected), Ok(actual)) => {
                assert_eq!(expected.0.data_type(), actual.0.data_type(), "{context}");
                assert_eq!(expected, &actual, "{context}: batches of {size}");
            }
            (Err(_), Err(refused)) => assert!(
                refusals.iter().any(|own| tests::same_refusal(own, &refused)),
                "{context}: batches of {size} refuse {refused:?}, no value's own refusal {refusals:?}"
            ),
            (expected, actual) => {
                panic!("{context}: alone {expected:?}, batches of {size} {actual:?}")
            }
        }
    }
}

/// The Arrow field paths below `field`, to `depth` levels.
#[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
fn paths(
    field: &arrow::datatypes::Field,
    depth: usize,
    prefix: &mut Vec<usize>,
    output: &mut Vec<Vec<usize>>,
) {
    if depth == 0 {
        return;
    }
    let children: Vec<&arrow::datatypes::FieldRef> = match field.data_type() {
        DataType::Struct(fields) => fields.iter().collect(),
        DataType::List(item) | DataType::FixedSizeList(item, _) => vec![item],
        _ => return,
    };
    for (index, child) in children.into_iter().enumerate() {
        prefix.push(index);
        output.push(prefix.clone());
        paths(child, depth - 1, prefix, output);
        let _ = prefix.pop();
    }
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod derived;

use derived::{Entry, Leaves, Shape};

fn shape<T: scale_info::TypeInfo + 'static>(
    name: &'static str,
    values: Vec<Vec<u8>>,
) -> (&'static str, PortableRegistry, u32, Vec<Vec<u8>>) {
    let (registry, id) = differential::registered::<T>();
    (name, registry, id, values)
}

/// The type and explicit values of each batch shape.
fn shapes() -> Vec<(&'static str, PortableRegistry, u32, Vec<Vec<u8>>)> {
    // A compact length takes one byte below 64, two below 16,384 and four from there.
    let lengths = [0_usize, 1, 63, 64, 16_384];
    let leaves = || {
        vec![
            Leaves::Started,
            Leaves::Applied(0),
            Leaves::Applied(1),
            Leaves::Pair(2, Compact(u64::MAX)),
            Leaves::Finished,
            Leaves::Applied(7),
            Leaves::Started,
            Leaves::Pair(3, Compact(1)),
            Leaves::Finished,
        ]
    };

    let wrapped = vec![
        leaves()
            .into_iter()
            .flat_map(|leaf| [Entry::Many(vec![4, 5]), Entry::One(leaf)])
            .collect::<Vec<_>>()
            .encode(),
    ];
    vec![
        shape::<Leaves>("mixed arms", leaves().iter().map(Encode::encode).collect()),
        shape::<Vec<Leaves>>(
            "list of arms",
            vec![leaves().encode(), Vec::<Leaves>::new().encode()],
        ),
        shape::<Vec<Entry>>("wrapped arms", wrapped),
        shape::<Vec<Option<Vec<Option<u16>>>>>(
            "nested lists of options",
            vec![
                Vec::<Option<Vec<Option<u16>>>>::new().encode(),
                vec![None, Some(vec![]), Some(vec![None, Some(7)])].encode(),
            ],
        ),
        shape::<((), [u8; 0], Vec<()>, Vec<([u16; 0], [((), [u8; 0]); 3])>)>(
            "zero-sized",
            lengths
                .iter()
                .map(|&length| {
                    let items = length % 128;
                    ((), [0_u8; 0], vec![(); items], vec![([0; 0], [((), [0; 0]); 3]); items])
                        .encode()
                })
                .collect(),
        ),
        shape::<Vec<(u8, bool)>>(
            "fixed items with invalid bytes",
            vec![
                vec![(1_u8, true); 3].encode(),
                [Compact(2_u32).encode(), vec![1, 1, 2, 2]].concat(),
                [Compact(3_u32).encode(), vec![1, 2, 1, 1, 1, 3]].concat(),
            ],
        ),
        shape::<[Option<u8>; 3]>(
            "an array of varying items",
            vec![[Some(1_u8), None, Some(2)].encode()],
        ),
        shape::<(Vec<[u16; 3]>, Vec<Vec<u32>>)>(
            "empty and fixed lists",
            vec![
                (Vec::<[u16; 3]>::new(), vec![Vec::<u32>::new(); 3]).encode(),
                (vec![[1_u16, 2, 3]], vec![vec![], vec![4_u32]]).encode(),
            ],
        ),
        shape::<(Option<Option<u8>>, Option<()>)>(
            "options of options and units",
            vec![(Some(Some(3_u8)), None::<()>).encode(), (Some(None::<u8>), Some(())).encode()],
        ),
        shape::<Vec<Shape>>(
            "enum rows split by variant",
            vec![
                vec![
                    Shape::Unit,
                    Shape::Fixed(9, false),
                    Shape::Varying(vec![1, 2], None),
                    Shape::Nested(vec![Some(vec![None]), None]),
                    Shape::Empty((), [], vec![(); 3]),
                    Shape::Fixed(10, true),
                ]
                .encode(),
            ],
        ),
        shape::<Shape>("enum", vec![Shape::Unit.encode(), Shape::Fixed(1, true).encode()]),
        shape::<(Vec<u16>, Vec<u8>, String)>(
            "compact lengths at their mode boundaries",
            lengths
                .iter()
                .map(|&length| {
                    (vec![7_u16; length], vec![8_u8; length], "s".repeat(length)).encode()
                })
                .collect(),
        ),
        shape::<Vec<(String, u16)>>("strings of invalid UTF-8 at several items", {
            // A walk passes a string's bytes unchecked; a decode refuses invalid UTF-8.
            let item = |text: &[u8]| (text.to_vec(), 7_u16);
            let (good, bad) = (item(b"ok"), item(&[0xFF, 0xFE]));
            let list = |items: Vec<(Vec<u8>, u16)>| items.encode();
            let whole = list(vec![bad.clone(), good.clone(), good.clone()]);
            let cut = whole[..whole.len() - 1].to_vec();
            vec![
                whole.clone(),
                list(vec![good.clone(), bad.clone(), good.clone()]),
                list(vec![good.clone(), good.clone(), bad.clone()]),
                list(vec![bad.clone(), good.clone(), bad.clone()]),
                // An invalid string, then an item its value ends inside.
                cut,
                [Compact(3_u32).encode(), bad.encode(), good.encode(), Compact(9_u32).encode()]
                    .concat(),
                list(vec![good.clone(); 5]),
            ]
        }),
        shape::<Vec<Vec<String>>>(
            "nested lists of strings",
            vec![
                vec![vec!["a".to_owned()], vec![], vec!["bc".to_owned(), String::new()]].encode(),
                [
                    Compact(2_u32).encode(),
                    vec!["d".to_owned()].encode(),
                    Compact(1_u32).encode(),
                    vec![4, 0xC3, 0x28],
                ]
                .concat(),
            ],
        ),
        shape::<(Compact<u32>, Vec<Compact<u128>>, [u8; 32], Vec<[u8; 32]>)>(
            "compacts and wide bytes",
            vec![(Compact(u32::MAX), vec![Compact(u128::MAX)], [3; 32], vec![[4; 32]]).encode()],
        ),
    ]
}

/// Decoding whole and selected rows in batches agrees with reading each row alone.
#[test]
fn batches_of_edge_shapes_decode_as_their_values_alone() {
    for (name, registry, id, mut values) in shapes() {
        let declared = differential::declared_of(registry, id);
        let mut suffixed = values.last().unwrap().clone();
        suffixed.push(0xA7);
        values.push(suffixed);
        let mut candidates = Vec::new();
        paths(&declared.field, 4, &mut Vec::new(), &mut candidates);
        let mut programs = vec![(declared.program(None), Vec::new())];
        programs.extend(candidates.into_iter().map(|path| {
            let selection = vec![path];
            (declared.program(Some(&selection)), selection)
        }));
        for (program, selection) in &programs {
            let context = format!("{name} {selection:?}");
            let mut rows: Vec<Option<&[u8]>> =
                values.iter().map(|value| Some(&value[..])).collect();
            agree(program, &rows, &context);
            let middle = rows.len() / 2;
            rows.insert(0, None);
            rows.insert(middle, None);
            rows.insert(middle, None);
            rows.push(None);
            agree(program, &rows, &format!("{context} with null rows"));
            let count = values.len();
            for (index, value) in values.iter().enumerate() {
                let (before, after) =
                    (&values[(index + count - 1) % count], &values[(index + 1) % count]);
                let length = value.len();
                let ends: Vec<_> = if length <= 64 {
                    (0..length).collect()
                } else {
                    vec![0, 1, 2, 3, 4, 5, length / 2, length - 2, length - 1]
                };
                for end in ends {
                    for (broken, then) in [
                        (value[..end].to_vec(), ""),
                        ([&value[..end], &[0xFF]].concat(), " then 0xff"),
                    ] {
                        agree(
                            program,
                            &[Some(before), Some(&broken), Some(after), None, Some(before)],
                            &format!("{context} with value {index} cut at {end}{then}"),
                        );
                    }
                }
            }
        }
    }

    let (registry, id) = differential::registered::<Leaves>();
    let program = differential::declared_of(registry, id).program(None);
    let good = Leaves::Finished.encode();
    let short = [0_u8, 1];
    let unknown = [9_u8];
    let own = alone(&program, &[Some(&unknown)]).unwrap_err();
    for at in 0..3 {
        let mut rows = [Some(good.as_slice()); 3];
        rows[at] = Some(&unknown);
        if at > 0 {
            rows[at - 1] = Some(&short);
        }
        agree(&program, &rows, "unknown mixed leaf");
        let refused = batched(&program, &rows, rows.len()).unwrap_err();
        assert!(tests::same_refusal(&refused, &own), "row {at}: {refused:?}");
    }
}

/// Items without bytes leave a list nothing but its length.
#[test]
fn a_list_of_items_without_bytes_is_its_length() {
    let length = u32::try_from(i32::MAX).unwrap();
    let max_encoded = Compact(length).encode();
    for (registry, id) in [
        differential::registered::<Vec<()>>(),
        differential::registered::<Vec<[bool; 0]>>(),
        differential::registered::<Vec<[u8; 0]>>(),
    ] {
        let mut input = &max_encoded[..];
        differential::declared_of(registry, id).skip().pass(&mut input).unwrap();
        assert_eq!(input, b"");
    }
    let (registry, id) = differential::registered::<Vec<()>>();
    let program = differential::declared_of(registry, id).program(None);
    let (rows, rests) = alone(&program, &[Some(&max_encoded)]).unwrap();
    assert_eq!(rows.as_list::<i32>().value_length(0), i32::MAX);
    assert_eq!(rests, [0]);

    let count: u32 = 1 << 16;
    let encoded = Compact(count).encode();
    for (registry, id) in
        [differential::registered::<Vec<[bool; 0]>>(), differential::registered::<Vec<[u8; 0]>>()]
    {
        let program = differential::declared_of(registry, id).program(None);
        let (rows, rests) = alone(&program, &[Some(&encoded)]).unwrap();
        let list = rows.as_list::<i32>();
        assert_eq!(list.value_length(0), i32::try_from(count).unwrap());
        assert_eq!(list.values().len(), usize::try_from(count).unwrap());
        assert_eq!(rests, [0]);
    }
}

/// A program for `Vec<[..[leaf; 65_536]..]>`, `depth` nested arrays deep.
fn nested_sequence(leaf: Option<scale_info::TypeDefPrimitive>, depth: usize) -> Program {
    let mut builder = PortableRegistryBuilder::new();
    let mut id = match leaf {
        None => builder.register_type(Type::new(
            Path::default(),
            Vec::new(),
            TypeDef::Tuple(scale_info::TypeDefTuple::new_portable(Vec::new())),
            Vec::new(),
        )),
        Some(primitive) => {
            let item = builder.register_type(Type::new(
                Path::default(),
                Vec::new(),
                TypeDef::Primitive(primitive),
                Vec::new(),
            ));
            builder.register_type(Type::new(
                Path::default(),
                Vec::new(),
                TypeDef::Array(TypeDefArray::new(0, UntrackedSymbol::from(item))),
                Vec::new(),
            ))
        }
    };
    for _ in 0..depth {
        id = builder.register_type(Type::new(
            Path::default(),
            Vec::new(),
            TypeDef::Array(TypeDefArray::new(65_536, UntrackedSymbol::from(id))),
            Vec::new(),
        ));
    }
    let seq = builder.register_type(Type::new(
        Path::default(),
        Vec::new(),
        TypeDef::Sequence(scale_info::TypeDefSequence::new(UntrackedSymbol::from(id))),
        Vec::new(),
    ));
    differential::declared_of(builder.finish(), seq).program(None)
}

/// A sequence of nested fixed arrays whose expanded row count overflows or exceeds memory refuses
/// with a memory error.
#[test]
fn nested_zero_byte_arrays_refuse_row_overflow_and_allocation() {
    let units = nested_sequence(None, 3);
    assert!(matches!(
        alone(&units, &[Some(&Compact(65_536_u32).encode())]),
        Err(DecodeError::Memory(MemoryError::Overflow))
    ));
    assert!(matches!(
        alone(&units, &[Some(&Compact(65_535_u32).encode())]),
        Err(DecodeError::Memory(MemoryError::Allocation))
    ));
    for primitive in [scale_info::TypeDefPrimitive::U8, scale_info::TypeDefPrimitive::Bool] {
        let program = nested_sequence(Some(primitive), 2);
        assert!(matches!(
            alone(&program, &[Some(&Compact(65_536_u32).encode())]),
            Err(DecodeError::Memory(MemoryError::Allocation))
        ));
    }
}
