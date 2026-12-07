//! A program decoding several values together writes the arrays, leaves the unconsumed bytes and
//! refuses as it does decoding each value alone. A batch that refuses one of its values consumes
//! its decoder: neither that batch's rows nor the rows appended before it can be read.

use crate::decode::DecodeError;
use crate::decode::program::Program;
use crate::decode::tests::differential::{
    Seed, finney, generate, inhabited, paths, registered, schema_of,
};
use crate::decode::tests::same_refusal;
use crate::memory::{Budget, Charge};
use crate::schema::Schema;
use arrow::array::ArrayRef;
use frame_metadata::RuntimeMetadata;
use parity_scale_codec::{Compact, Encode};
use scale_info::PortableRegistry;
use std::sync::Arc;

/// A column's arrays and each value's unconsumed byte count.
type Decoded = Result<(ArrayRef, Vec<usize>), DecodeError>;

/// `rows` appended one value at a time; `None` is a null row.
fn alone(program: &Program, rows: &[Option<&[u8]>]) -> Decoded {
    let mut charge = Charge::default();
    let mut decoder = program.decoder(rows.len(), 0, &mut charge)?;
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
    let mut decoder = program
        .decoder(1, 0, &mut charge)
        .and_then(|decoder| decoder.extend(&mut [], &mut charge))?;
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
                refusals.iter().any(|own| same_refusal(own, &refused)),
                "{context}: batches of {size} refuse {refused:?}, no value's own refusal {refusals:?}"
            ),
            (expected, actual) => {
                panic!("{context}: alone {expected:?}, batches of {size} {actual:?}")
            }
        }
    }
}

fn generated(types: &PortableRegistry, id: u32, count: u64) -> Vec<Vec<u8>> {
    (0..count)
        .map(|seed| {
            let mut seed = Seed::new((u64::from(id) << 8) | seed);
            let mut bytes = Vec::new();
            generate(types, id, &mut seed, 0, &mut bytes);
            bytes
        })
        .collect()
}

/// `values` as rows, then with null rows before, between and after them; then each value cut
/// short at each of its `ends`, alone and followed by an invalid byte, between its neighbours and
/// before a null row and the next value.
fn rows_agree(
    program: &Program,
    values: &[Vec<u8>],
    ends: impl Fn(&[u8]) -> Vec<usize>,
    context: &str,
) {
    let mut rows: Vec<Option<&[u8]>> = values.iter().map(|value| Some(&value[..])).collect();
    agree(program, &rows, context);
    let middle = rows.len() / 2;
    rows.insert(0, None);
    rows.insert(middle, None);
    rows.insert(middle, None);
    rows.push(None);
    agree(program, &rows, &format!("{context} with null rows"));
    let count = values.len();
    for (index, value) in values.iter().enumerate() {
        let (before, after) = (&values[(index + count - 1) % count], &values[(index + 1) % count]);
        for end in ends(value) {
            for (broken, then) in
                [(value[..end].to_vec(), ""), ([&value[..end], &[0xFF]].concat(), " then 0xff")]
            {
                agree(
                    program,
                    &[Some(before), Some(&broken), Some(after), None, Some(before)],
                    &format!("{context} with value {index} cut at {end}{then}"),
                );
            }
        }
    }
}

/// The start, middle and end of a value.
fn few(value: &[u8]) -> Vec<usize> {
    let mut ends = vec![0, value.len() / 2, value.len().saturating_sub(1)];
    ends.dedup();
    ends
}

/// Every cut of a short value; the first bytes, middle and last bytes of a longer one.
fn many(value: &[u8]) -> Vec<usize> {
    let length = value.len();
    if length <= 64 {
        return (0..length).collect();
    }
    vec![0, 1, 2, 3, 4, 5, length / 2, length - 2, length - 1]
}

/// Every accepted type of the kept metadata, whole and selected by single paths, decodes its
/// generated values in batches as it decodes them alone, with null rows and with a refused value
/// among them.
#[test]
fn batches_of_every_type_decode_as_their_values_alone() {
    let owner = finney();
    let RuntimeMetadata::V16(metadata) = &owner.1 else { panic!("kept V16 metadata") };
    let types = &metadata.types;
    let base = Schema::new(Arc::clone(&owner), &crate::schema::tests::IDENTITY, &[]).unwrap();
    let (mut accepted, mut selections) = (0, 0);
    for ty in &types.types {
        if !inhabited(types, ty.id, 0) {
            continue;
        }
        let Ok(schema) = base.select(&[("value", ty.id)]) else {
            continue;
        };
        accepted += 1;
        let values = generated(types, ty.id, 8);
        let program = Program::new(&schema, 0).unwrap();
        rows_agree(&program, &values, few, &format!("type {}", ty.id));
        let mut candidates = Vec::new();
        paths(&schema.columns()[0].1, 2, &mut Vec::new(), &mut candidates);
        let step = candidates.len().div_ceil(3).max(1);
        for path in candidates.into_iter().step_by(step) {
            let program = Program::selected(&schema, 0, core::slice::from_ref(&path)).unwrap();
            rows_agree(&program, &values, few, &format!("type {} path {path:?}", ty.id));
            selections += 1;
        }
    }
    assert!(accepted > 500, "{accepted} accepted types");
    assert!(selections > 200, "{selections} selections");
}

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod derived;

use derived::{Entry, Leaves, Shape};

/// The type of each edge shape and values beyond the generated ones.
fn shapes() -> Vec<(&'static str, PortableRegistry, u32, Vec<Vec<u8>>)> {
    fn shape<T: scale_info::TypeInfo + 'static>(
        name: &'static str,
        values: Vec<Vec<u8>>,
    ) -> (&'static str, PortableRegistry, u32, Vec<Vec<u8>>) {
        let (registry, id) = registered::<T>();
        (name, registry, id, values)
    }
    // A compact length takes one byte below 64, two below 16,384 and four from there.
    let lengths = [0_usize, 1, 63, 64, 16_384];
    vec![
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
        shape::<[Option<u8>; 3]>("an array of varying items", vec![]),
        shape::<(Vec<[u16; 3]>, Vec<Vec<u32>>)>(
            "empty and fixed lists",
            vec![
                (Vec::<[u16; 3]>::new(), vec![Vec::<u32>::new(); 3]).encode(),
                (vec![[1_u16, 2, 3]], vec![vec![], vec![4_u32]]).encode(),
            ],
        ),
        shape::<(Option<Option<u8>>, Option<()>)>("options of options and units", vec![]),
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

/// Generated edge shapes  -  null rows and padding, empty lists, nested lists of options,
/// zero-sized types, compact lengths at their mode boundaries, fixed items of invalid bytes  -  whole
/// and selected by every path, and cuts of each value, decode in batches as their values decode
/// alone.
#[test]
fn batches_of_edge_shapes_decode_as_their_values_alone() {
    for (name, registry, id, extra) in shapes() {
        let schema = schema_of(registry.clone(), id);
        let mut values = extra;
        values.extend(generated(&registry, id, 12));
        let mut candidates = Vec::new();
        paths(&schema.columns()[0].1, 4, &mut Vec::new(), &mut candidates);
        let mut programs = vec![(Program::new(&schema, 0).unwrap(), Vec::new())];
        programs.extend(candidates.into_iter().map(|path| {
            let selection = vec![path];
            (Program::selected(&schema, 0, &selection).unwrap(), selection)
        }));
        for (program, selection) in &programs {
            rows_agree(program, &values, many, &format!("{name} {selection:?}"));
        }
    }
}

/// Every buffer of `data` and its children, validity included, as bytes.
fn buffers(data: &arrow::array::ArrayData, out: &mut Vec<Vec<u8>>) {
    out.push(match data.nulls() {
        Some(nulls) => nulls.buffer().as_slice().to_vec(),
        None => Vec::new(),
    });
    out.extend(data.buffers().iter().map(|buffer| buffer.as_slice().to_vec()));
    for child in data.child_data() {
        buffers(child, out);
    }
}

/// A variant whose arms are leaves writes rows of mixed arms  -  as the root, as a list's items and
/// inside another variant's arm  -  byte for byte as each value alone does, and refuses an unknown
/// index at the first, middle or last row as that value alone refuses, before a short arm of an
/// earlier row.
#[test]
fn a_variant_of_leaf_arms_decodes_mixed_rows_and_refuses_an_unknown_index_at_any_row() {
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
    let roots: Vec<Vec<u8>> = leaves().iter().map(Encode::encode).collect();
    let lists = vec![leaves().encode(), Vec::<Leaves>::new().encode()];
    let wrapped = vec![
        leaves()
            .into_iter()
            .flat_map(|leaf| [Entry::Many(vec![4, 5]), Entry::One(leaf)])
            .collect::<Vec<_>>()
            .encode(),
    ];
    let unknown = [9_u8];
    for (name, (registry, id), values) in [
        ("root", registered::<Leaves>(), roots),
        ("list", registered::<Vec<Leaves>>(), lists),
        ("wrapped", registered::<Vec<Entry>>(), wrapped),
    ] {
        let program = Program::new(&schema_of(registry, id), 0).unwrap();
        rows_agree(&program, &values, many, name);
        let rows: Vec<Option<&[u8]>> = values.iter().map(|value| Some(&value[..])).collect();
        let mut expected = Vec::new();
        buffers(&alone(&program, &rows).unwrap().0.to_data(), &mut expected);
        let mut actual = Vec::new();
        buffers(&batched(&program, &rows, rows.len()).unwrap().0.to_data(), &mut actual);
        assert_eq!(expected, actual, "{name}: buffers");
    }
    let program = {
        let (registry, id) = registered::<Leaves>();
        Program::new(&schema_of(registry, id), 0).unwrap()
    };
    let roots: Vec<Vec<u8>> = leaves().iter().map(Encode::encode).collect();
    let own = alone(&program, &[Some(&unknown)]).unwrap_err();
    let short = [0_u8, 1];
    for row in [0, roots.len() / 2, roots.len() - 1] {
        let mut rows: Vec<Option<&[u8]>> = roots.iter().map(|value| Some(&value[..])).collect();
        rows[row] = Some(&unknown);
        if row > 0 {
            rows[row - 1] = Some(&short);
        }
        for size in [1, 2, 3, rows.len()] {
            let Err(refused) = batched(&program, &rows, size) else {
                panic!("row {row}: batches of {size} decode an unknown index")
            };
            if size == rows.len() {
                assert!(same_refusal(&refused, &own), "row {row}: batches of {size}");
            }
            assert!(
                same_refusal(&refused, &own)
                    || same_refusal(&refused, &alone(&program, &[Some(&short)]).unwrap_err()),
                "row {row}: batches of {size} refuse {refused:?}"
            );
        }
    }
}

#[test]
fn a_refused_null_append_preserves_the_batch_for_retry() {
    let (registry, id) = registered::<u32>();
    let program = Program::new(&schema_of(registry, id), 0).unwrap();
    let budget = Arc::new(Budget::new(1_000_000).unwrap());
    let mut charge = budget.charge(0).unwrap();
    let mut decoder = program.decoder(1, 0, &mut charge).unwrap();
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
    let (registry, id) = registered::<u32>();
    let program = Program::new(&schema_of(registry, id), 0).unwrap();
    for rows in [1, 17] {
        let filled = |charge: &mut Charge| {
            let mut decoder = program.decoder(rows, 0, charge).unwrap();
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
            let mut charge = Arc::new(Budget::new(pair[1] - 1).unwrap()).charge(0).unwrap();
            let error = filled(&mut charge).finish(&mut charge).unwrap_err();
            assert!(
                matches!(error, DecodeError::InsufficientMemory { requested } if requested == pair[1] - pair[0])
            );
            assert_eq!(charge.bytes(), pair[0]);
        }
    }
}
