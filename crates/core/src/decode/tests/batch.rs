//! A program decoding several values together writes the arrays, leaves the unconsumed bytes and
//! refuses as it does decoding each value alone. A batch that refuses one of its values consumes
//! its decoder: neither that batch's rows nor the rows appended before it can be read.

use std::sync::Arc;

use arrow::array::ArrayRef;
use arrow::datatypes::DataType;
use parity_scale_codec::{Compact, Encode};
use scale_info::PortableRegistry;

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::decode::tests::{self, differential};
use crate::memory::{Budget, Charge};

/// A column's arrays and each value's unconsumed byte count.
type Decoded = Result<(ArrayRef, Vec<usize>), DecodeError>;

/// `rows` appended one value at a time; `None` is a null row.
fn alone(program: &Program, rows: &[Option<&[u8]>]) -> Decoded {
    let mut charge = Charge::default();
    let mut decoder = program.decoder(rows.len(), &mut charge)?;
    let mut rests = Vec::new();
    for row in rows {
        match row {
            Some(row) => {
                let (next, rest) = decoder.append(row, &mut charge)?;
                rests.push(rest.len());
                decoder = next;
            }
            None => decoder.append_null(&mut charge)?,
        }
    }
    Ok((Arc::clone(decoder.finish(&mut charge)?.value()), rests))
}

/// `rows` decoded in batches of at most `size` values, each run of values between null rows cut
/// into such batches, after an empty batch, by a decoder sized for one row.
fn batched(program: &Program, rows: &[Option<&[u8]>], size: usize) -> Decoded {
    let mut charge = Charge::default();
    let mut decoder =
        program.decoder(1, &mut charge).and_then(|decoder| decoder.extend(&mut [], &mut charge))?;
    let mut rests = Vec::new();
    for run in rows.chunk_by(|left, right| left.is_some() == right.is_some()) {
        for batch in run.chunks(size) {
            let mut inputs: Vec<&[u8]> = batch.iter().flatten().copied().collect();
            if inputs.is_empty() {
                for _ in batch {
                    decoder.append_null(&mut charge)?;
                }
            } else {
                decoder = decoder.extend(&mut inputs, &mut charge)?;
                rests.extend(inputs.iter().map(|rest| rest.len()));
            }
        }
    }
    Ok((Arc::clone(decoder.finish(&mut charge)?.value()), rests))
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
        shape::<((), [u8; 0], Vec<()>, Vec<[u16; 0]>)>(
            "zero-sized",
            lengths
                .iter()
                .map(|&length| {
                    ((), [0_u8; 0], vec![(); length % 128], vec![[0_u16; 0]; 2]).encode()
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

#[test]
fn a_refused_null_append_preserves_the_batch_for_retry() {
    let (registry, id) = differential::registered::<u32>();
    let program = differential::declared_of(registry, id).program(None);
    let budget = Arc::new(Budget::try_new(1_000_000).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let mut decoder = program.decoder(1, &mut charge).unwrap();
    decoder.append_null(&mut charge).unwrap();
    let held = charge.bytes();
    let competing = budget.charge(budget.limit() - held).unwrap();
    assert!(matches!(
        decoder.append_null(&mut charge),
        Err(DecodeError::InsufficientMemory { requested: _ })
    ));
    assert_eq!(charge.bytes(), held);
    drop(competing);
    decoder.append_null(&mut charge).unwrap();
    let column = decoder.finish(&mut charge).unwrap();
    assert_eq!(column.value().len(), 2);
    assert_eq!(column.value().null_count(), 2);
}

#[test]
fn all_null_finalization_preserves_each_allocation_refusal() {
    let (registry, id) = differential::registered::<u32>();
    let program = differential::declared_of(registry, id).program(None);
    for rows in [1, 17] {
        let filled = |charge: &mut Charge| {
            let mut decoder = program.decoder(rows, charge).unwrap();
            for _ in 0..rows {
                decoder.append_null(charge).unwrap();
            }
            decoder
        };
        let sizes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let observed = Arc::clone(&sizes);
        let budget = Arc::new(
            Budget::with_reservation(1_000_000, move |size| {
                observed.lock().unwrap().push(size);
                Ok(())
            })
            .unwrap(),
        );
        let mut charge = budget.charge(0).unwrap();
        let decoder = filled(&mut charge);
        let before = sizes.lock().unwrap().len() - 1;
        let column = decoder.finish(&mut charge).unwrap();
        assert_eq!(column.value().len(), rows);
        assert_eq!(column.value().null_count(), rows);
        let sizes = sizes.lock().unwrap();
        let finish = &sizes[before..];
        assert_eq!(finish.len(), 3);
        assert!(finish[1] > finish[0]);
        assert_eq!(finish[2] - finish[1], rows * 3 * (size_of::<u32>() + 1));
        for pair in finish.windows(2) {
            let mut charge = Arc::new(Budget::try_new(pair[1] - 1).unwrap()).charge(0).unwrap();
            let error = filled(&mut charge).finish(&mut charge).unwrap_err();
            assert!(
                matches!(error, DecodeError::InsufficientMemory { requested } if requested == pair[1] - pair[0])
            );
            assert_eq!(charge.bytes(), pair[0]);
        }
    }
}

#[test]
fn empty_extend_allocates_and_charges_nothing() {
    let (registry, id) = differential::registered::<u32>();
    let program = differential::declared_of(registry, id).program(None);
    let mut setup = Charge::default();
    let probe = program.decoder(16, &mut setup).unwrap();
    let header_bytes = setup.bytes();
    drop(probe);

    let budget = Arc::new(Budget::try_new(header_bytes).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let decoder = program.decoder(16, &mut charge).unwrap();
    assert_eq!(budget.remaining(), 0);
    let decoder = decoder.extend(&mut [], &mut charge).unwrap();
    assert_eq!(charge.bytes(), header_bytes);
    let mut finish_charge = Charge::default();
    let column = decoder.finish(&mut finish_charge).unwrap();
    assert_eq!(column.value().len(), 0);
}
