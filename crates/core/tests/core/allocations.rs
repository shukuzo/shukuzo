use core::sync::atomic::{AtomicUsize, Ordering};
use std::alloc::System;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Field, FieldRef, UInt32Type, UInt64Type};
use frame_decode::storage::StorageHasher;
use parity_scale_codec::{Compact, Decode as _, Encode};
use scale_info::Path;
use shukuzo_core::decode::DecodeError;
use shukuzo_core::decode::program::Program;
use shukuzo_core::error::ErrorKind;
use shukuzo_core::memory::{Budget, Charge, MemoryError};
use shukuzo_core::merkle::{Element, Entry, Key, MerkleValues, Row, StorageBytes};
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::storage::{self, KeyBatch};
use shukuzo_test_utils::allocations::{Calls, Counting};
use sp_runtime::generic::Era;
use sp_runtime::traits::BlakeTwo256;
use trie_db::node::Value;
use trie_db::{NibbleSlice, NodeCodec as _};

use crate::support::schema::{Declared, schema};

#[global_allocator]
static ALLOCATOR: Counting<System> = Counting(System);

#[test]
fn storage_key_decoding_allocates_one_scratch_and_parts_vector() {
    let declared = schema::<Vec<u8>>();
    let programs = [declared.program()];
    for bytes in [0, 32] {
        let encoded = vec![7_u8; bytes].encode();
        for hasher in
            [StorageHasher::Identity, StorageHasher::Twox64Concat, StorageHasher::Blake2_128Concat]
        {
            let hash = match hasher {
                StorageHasher::Identity => Vec::new(),
                StorageHasher::Twox64Concat => sp_crypto_hashing::twox_64(&encoded).to_vec(),
                StorageHasher::Blake2_128Concat => sp_crypto_hashing::blake2_128(&encoded).to_vec(),
                StorageHasher::Blake2_128
                | StorageHasher::Blake2_256
                | StorageHasher::Twox128
                | StorageHasher::Twox256 => unreachable!(),
            };
            let suffix = [hash, encoded.clone()].concat();
            for count in [1, 16, 256] {
                let suffixes = vec![suffix.as_slice(); count];
                let mut inputs = vec![encoded.as_slice(); count];
                let mut charge = Charge::default();
                let (column, direct) = shukuzo_test_utils::allocations::counted(|| {
                    programs[0]
                        .decoder(count, &mut charge)
                        .unwrap()
                        .extend(&mut inputs, &mut charge)
                        .unwrap()
                        .finish(&mut charge)
                        .unwrap()
                });
                let (batch, calls) = shukuzo_test_utils::allocations::counted(|| {
                    KeyBatch::try_new(&programs, &[hasher], &suffixes, &mut Charge::default())
                        .unwrap()
                });
                let (field, values) = batch.columns().next().unwrap();
                assert_eq!(field, column.field());
                assert_eq!(values.as_ref(), column.value().as_ref());
                assert_eq!(calls.allocations, direct.allocations + 2, "{hasher:?}");
            }
        }
    }
}

#[test]
fn storage_key_encoding_allocates_each_suffix_once() {
    for bytes in [0, 32, 4096] {
        let encoded = vec![7_u8; bytes].encode();
        for hasher in
            [StorageHasher::Identity, StorageHasher::Twox64Concat, StorageHasher::Blake2_128Concat]
        {
            let width = hasher.len_excluding_key();
            let mut suffix = Vec::with_capacity(width + encoded.len());
            let (_, calls) = shukuzo_test_utils::allocations::counted(|| {
                storage::append_reversible_key(hasher, &encoded, &mut suffix).unwrap();
            });
            assert_eq!(&suffix[width..], encoded);
            assert_eq!(calls.allocations, 0, "{hasher:?}");
            assert_eq!(calls.bytes, 0, "{hasher:?}");
        }
    }
}

#[test]
fn merkle_absent_deletion_shares_payloads_with_bounded_allocations() {
    for count in [1_usize, 309] {
        let mut keys: Vec<_> =
            (0..count).map(|index| sp_crypto_hashing::blake2_256(&index.to_le_bytes())).collect();
        keys.sort_unstable();
        let depths = shukuzo_core::merkle::descendant_depths(keys.iter().map(<[u8; 32]>::as_slice));
        let rows = keys
            .iter()
            .zip(depths)
            .map(|(key, depth)| {
                let partial = NibbleSlice::new_offset(key, depth);
                let node = sp_trie::NodeCodec::<BlakeTwo256>::leaf_node(
                    partial.right_iter(),
                    partial.len(),
                    Value::Inline(&[7]),
                );
                Row { entry: Entry::of(key).into_owned(), value: StorageBytes::inline(node) }
            })
            .collect();
        let parent = MerkleValues::try_new(rows).unwrap();
        let root = parent.root();
        let deletion = vec![(Entry::of(&[0xFF; 31]).into_owned(), None)];
        assert!(parent.position(deletion[0].0.bytes()).is_none());
        let (next, calls) = shukuzo_test_utils::allocations::counted(|| {
            parent.apply(deletion, |_, _| panic!("no new row"))
        });
        let next = next.unwrap();
        assert!(calls.allocations <= 5, "{calls:?}");
        assert_eq!(next.root(), root);
        for (old, new) in parent.elements().iter().zip(next.elements()) {
            let (Element::Prefix { node: old, id: _ }, Element::Prefix { node: new, id: _ }) =
                (old, new)
            else {
                panic!("prefix entries")
            };
            assert!(Arc::ptr_eq(old, new));
        }
    }
}

#[test]
fn entry_skip_allocates_nothing_and_matches_owned_decode() {
    let entries = [
        Entry::Main(Key::Prefix([7; 32])),
        Entry::Main(Key::Short(b":code".to_vec().into())),
        Entry::Main(Key::ChildRoots),
        Entry::Child(vec![3; 4096].into()),
        Entry::Extrinsics,
        Entry::Index(Path {
            segments: vec!["pallet".into(), "\u{442}\u{438}\u{43f}".into(), "X".repeat(4096)],
        }),
    ];
    for entry in entries {
        let mut encoded = entry.encode();
        encoded.push(0xA7);
        let mut owned = encoded.as_slice();
        let (decoded, calls) =
            shukuzo_test_utils::allocations::counted(|| Entry::decode(&mut owned).unwrap());
        let owned_allocations = calls.allocations;
        assert_eq!(decoded, entry);
        if matches!(entry, Entry::Main(Key::Short(_)) | Entry::Child(_) | Entry::Index(_)) {
            assert!(owned_allocations > 0);
        }
        let mut skipped = encoded.as_slice();
        let (result, calls) =
            shukuzo_test_utils::allocations::counted(|| Entry::skip(&mut skipped));
        result.unwrap();
        assert_eq!(calls.allocations, 0);
        assert_eq!(skipped, owned);
        assert_eq!(skipped, [0xA7]);
        for end in 0..encoded.len() - 1 {
            let input = &encoded[..end];
            assert_eq!(Entry::skip(&mut &*input).is_ok(), Entry::decode(&mut &*input).is_ok());
        }
    }
    for invalid in [vec![6], vec![1, 1, 0], vec![1, 128], vec![5, 4, 4, 0xFF], vec![0; 31]] {
        assert!(Entry::skip(&mut invalid.as_slice()).is_err());
        let _ = Entry::decode(&mut invalid.as_slice()).unwrap_err();
    }
}

#[derive(Encode, scale_info::TypeInfo)]
struct Inner {
    values: Vec<u64>,
}

#[derive(Encode, scale_info::TypeInfo)]
struct Outer {
    inner: Vec<Inner>,
    values: Vec<u64>,
}

#[derive(Encode, scale_info::TypeInfo)]
struct Nested {
    children: Vec<Self>,
    values: Vec<u64>,
}

#[test]
fn list_and_recursive_growth_is_admitted_before_allocation() {
    let values = vec![7_u64; 4096];
    let cases = [
        (schema::<Vec<Vec<u64>>>(), vec![values.clone()].encode()),
        (
            schema::<Outer>(),
            Outer { inner: vec![Inner { values: values.clone() }], values: Vec::new() }.encode(),
        ),
    ];
    for (schema, encoded) in cases {
        refuses(
            &schema,
            &encoded,
            "list elements escaped admission",
            values.len() * size_of::<u64>(),
        );
    }
    // reason: a recursive value is opaque, so its allocation is its SCALE bytes, admitted with
    // the batch's bytes.
    let encoded = Nested {
        children: vec![Nested { children: Vec::new(), values: values.clone() }],
        values: Vec::new(),
    }
    .encode();
    refuses(&schema::<Nested>(), &encoded, "opaque bytes escaped admission", encoded.len());

    let declared = schema::<Vec<u64>>();
    let program = declared.program();
    let encoded = values.encode();
    let growth = 3 * values.len() * (size_of::<u64>() + 1);
    let requests = Arc::new(AtomicUsize::new(0));
    let hits = Arc::clone(&requests);
    let current = AtomicUsize::new(0);
    let budget = Arc::new(
        Budget::with_reservation(8_000_000, move |next| {
            let previous = current.swap(next, Ordering::Relaxed);
            if next.checked_sub(previous) == Some(growth) {
                let _ = hits.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        })
        .unwrap(),
    );
    let mut charge = budget.charge(0).unwrap();
    let decoder = program.decoder(1, &mut charge).unwrap();
    let other = budget.charge(budget.limit() - charge.bytes() - growth + 1).unwrap();
    let (result, calls) =
        shukuzo_test_utils::allocations::counted(|| decoder.append(&encoded, &mut charge));
    let error = result.unwrap_err();
    assert_eq!(requests.load(Ordering::Relaxed), 1);
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(matches!(error, DecodeError::InsufficientMemory { requested } if requested == growth));
    assert!(calls.allocations <= 1, "{calls:?}");
    assert!(calls.bytes <= size_of::<usize>() as u64, "{calls:?}");

    drop(other);
    drop(charge);
    let mut charge = budget.charge(0).unwrap();
    requests.store(0, Ordering::Relaxed);
    let (decoder, rest) =
        program.decoder(1, &mut charge).unwrap().append(&encoded, &mut charge).unwrap();
    assert_eq!(rest, [0_u8; 0]);
    let column = decoder.finish(&mut charge).unwrap();
    assert_eq!(requests.load(Ordering::Relaxed), 1);
    assert_eq!(column.value().len(), 1);
    assert_eq!(column.value().null_count(), 0);
    let list = column.value().as_list::<i32>();
    assert_eq!(list.value_offsets(), &[0, values.len() as i32]);
    assert_eq!(list.values().null_count(), 0);
    assert_eq!(list.values().as_primitive::<UInt64Type>().values().as_ref(), values.as_slice());
}

#[test]
fn skewed_byte_columns_admit_growth_before_allocation() {
    let schema = schema::<(Vec<u8>, String)>();
    for value in [(vec![7; 32768], String::new()), (Vec::new(), "x".repeat(32768))] {
        let encoded = value.encode();
        refuses(&schema, &encoded, "skewed byte column escaped admission", 32768);
    }
}

fn refuses(declared: &Declared, encoded: &[u8], escaped: &str, allocation: usize) {
    let rejected = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&rejected);
    let budget = Budget::with_reservation(8191, move |size| {
        if size > 8191 {
            observed.store(size, Ordering::Relaxed);
        }
        Ok(())
    })
    .unwrap();
    let mut charge = Arc::new(budget).charge(0).unwrap();
    let program = declared.program();
    let (result, calls) = shukuzo_test_utils::allocations::counted(|| {
        program.decoder(1, &mut charge)?.append(encoded, &mut charge)
    });
    assert!(result.is_err(), "{escaped}");
    let error = result.err().unwrap();
    assert_eq!(error.kind(), ErrorKind::Exhausted);
    assert!(
        matches!(error, DecodeError::InsufficientMemory { requested } if requested == rejected.load(Ordering::Relaxed) - charge.bytes())
    );
    assert!(calls.bytes < allocation as u64);
}

#[test]
fn selecting_wide_leaf_paths_allocates_only_the_result_and_one_scratch() {
    for width in [1, 16, 256] {
        let children: Vec<FieldRef> = (0..width)
            .map(|index| Arc::new(Field::new(format!("field_{index}"), DataType::UInt32, false)))
            .collect();
        let field = Arc::new(
            Field::new("value", DataType::Struct(children.clone().into()), false)
                .with_metadata(HashMap::from([("kind".into(), "record".into())])),
        );
        let paths: Vec<_> = (0..width).map(|index| vec![index]).collect();
        let paths: Vec<_> = paths.iter().map(Vec::as_slice).collect();
        let (expected, floor) = shukuzo_test_utils::allocations::counted(|| {
            Arc::new(
                field.as_ref().clone().with_data_type(DataType::Struct(children.clone().into())),
            )
        });
        let (selected, calls) = shukuzo_test_utils::allocations::counted(|| {
            shukuzo_core::decode::select(&field, &paths).unwrap()
        });
        assert_eq!(selected, expected);
        let DataType::Struct(fields) = selected.data_type() else {
            panic!("selected leaf paths keep their struct");
        };
        for (selected, original) in fields.iter().zip(&children) {
            assert!(Arc::ptr_eq(selected, original));
        }
        assert!(
            calls.allocations <= floor.allocations + 1,
            "{width} fields: {calls:?}, Arrow {floor:?}"
        );
        assert!(
            calls.bytes <= floor.bytes + (4 * size_of::<&[usize]>()) as u64,
            "{width} fields: scratch capacity follows a child group, not all paths: {calls:?}, Arrow {floor:?}",
        );
    }
}

#[derive(Encode, scale_info::TypeInfo)]
struct Fixed {
    balance: u64,
    block: u32,
    account: [u8; 32],
    pair: (u16, i8),
}

/// Runs `program` over `values` as one batch: the allocations it made.
fn batch(program: &Program, values: &[Vec<u8>]) -> usize {
    let mut inputs: Vec<&[u8]> = values.iter().map(Vec::as_slice).collect();
    let (column, calls) = shukuzo_test_utils::allocations::counted(|| {
        let mut charge = Charge::default();
        program
            .decoder(values.len(), &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap()
    });
    assert_eq!(column.value().len(), values.len());
    assert!(inputs.iter().all(|rest| rest.is_empty()));
    calls.allocations as usize
}

fn fixed(count: u32) -> Vec<Vec<u8>> {
    (0..count)
        .map(|row| {
            Fixed {
                balance: u64::from(row) << 20,
                block: row,
                account: [row as u8; 32],
                pair: (row as u16, (row as i8).wrapping_neg()),
            }
            .encode()
        })
        .collect()
}

/// A batch of a fixed layout allocates alike for one row or a thousand.
#[test]
fn a_fixed_layout_batch_costs_the_same_allocations_for_any_row_count() {
    let declared = schema::<Fixed>();
    let whole = declared.program();
    assert_eq!(batch(&whole, &fixed(1)), batch(&whole, &fixed(1000)));
    let balance = declared.selected(&[&[0]]);
    assert_eq!(batch(&balance, &fixed(1)), batch(&balance, &fixed(1000)));
}

fn array_allocations<const N: usize>(count: usize) -> Calls {
    let declared = schema::<[u32; N]>();
    let program = declared.program();
    let values: Vec<[u32; N]> = (0..count)
        .map(|row| core::array::from_fn(|item| (row * N + item) as u32 ^ 0x8123_4567))
        .collect();
    let encoded: Vec<_> = values
        .iter()
        .map(|value| {
            let mut bytes = value.encode();
            bytes.extend_from_slice(&[0xA7, 0x19]);
            bytes
        })
        .collect();
    let mut inputs: Vec<_> = encoded.iter().map(Vec::as_slice).collect();
    let (column, mut calls) = shukuzo_test_utils::allocations::counted(|| {
        let mut charge = Charge::default();
        program
            .decoder(count, &mut charge)
            .unwrap()
            .extend(&mut inputs, &mut charge)
            .unwrap()
            .finish(&mut charge)
            .unwrap()
    });
    assert!(inputs.iter().all(|rest| *rest == [0xA7, 0x19]));
    let expected: Vec<_> = values.iter().flatten().copied().collect();
    assert_eq!(
        column.value().as_fixed_size_list().values().as_primitive::<UInt32Type>().values().as_ref(),
        expected.as_slice(),
    );
    for (row, value) in values.iter().enumerate() {
        assert_eq!(declared.encode(column.value().as_ref(), row).unwrap(), Some(value.encode()));
    }
    calls.bytes -= (count * N * size_of::<u32>()) as u64;
    calls
}

#[test]
fn fixed_array_width_adds_only_the_scalar_column_bytes() {
    for count in [16, 256] {
        let narrow = array_allocations::<4>(count);
        for wide in [array_allocations::<16>(count), array_allocations::<64>(count)] {
            assert_eq!(wide.allocations, narrow.allocations, "{count} rows");
            assert_eq!(
                wide.bytes, narrow.bytes,
                "{count} rows: temporary storage must not grow with the array width",
            );
        }
    }
}

/// A program's size grows with its selection and holds at least itself and its field.
#[test]
fn a_larger_selection_holds_more_bytes() {
    let declared = schema::<Fixed>();
    let one = declared.selected(&[&[0]]);
    let two = declared.selected(&[&[0], &[2]]);
    let whole = declared.program();
    assert!(
        one.retained_bytes() < two.retained_bytes(),
        "{} {}",
        one.retained_bytes(),
        two.retained_bytes()
    );
    assert!(
        two.retained_bytes() < whole.retained_bytes(),
        "{} {}",
        two.retained_bytes(),
        whole.retained_bytes()
    );
    for program in [&one, &two, &whole] {
        assert!(program.retained_bytes() >= size_of::<Program>() + program.field().size());
    }
}

#[test]
fn scale_refuses_a_vector_without_allocating_its_buffer() {
    let bytes = vec![7_u8; 8192].encode();
    let ((result, remaining), refused) = shukuzo_test_utils::allocations::counted(|| {
        let mut budget = Budget::try_new(1).unwrap();
        let result = shukuzo_core::scale::decode_all_with::<Vec<u8>, _, _, _>(
            &bytes,
            |bytes| budget.spend(bytes),
            |error| panic!("allocation refusal should stay typed: {error}"),
        );
        (result, budget.remaining())
    });
    assert!(matches!(result, Err(MemoryError::Exhausted)));
    assert_eq!(remaining, 1);
    assert_eq!(refused.allocations, 0);
    assert_eq!(refused.bytes, 0);

    let mut budget = Budget::try_new(8192).unwrap();
    let (value, admitted) = shukuzo_test_utils::allocations::counted(|| {
        shukuzo_core::scale::decode_all_with::<Vec<u8>, _, _, _>(
            &bytes,
            |bytes| budget.spend(bytes),
            |error| panic!("the exact limit should admit the vector: {error}"),
        )
        .unwrap()
    });
    assert_eq!(value, vec![7_u8; 8192]);
    assert_eq!(budget.remaining(), 0);
    assert_eq!(admitted.allocations, 1);
    assert_eq!(admitted.bytes, 8192);
}

#[test]
fn scanner_reserves_its_workspace_before_allocating() {
    let declared = schema::<Option<Vec<(u32, Compact<u32>)>>>();
    let mut charge = crate::support::decode::limited(1);
    let selection = crate::support::schema::scan_selection();
    let (result, refused) = shukuzo_test_utils::allocations::counted(|| {
        Program::reporting(
            &declared.binding(),
            &selection,
            shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(Some(0))),
            &mut charge,
        )
    });
    let AlignmentError::Decode(DecodeError::InsufficientMemory { requested }) = result.unwrap_err()
    else {
        panic!("expected insufficient memory");
    };
    assert!(requested > 1);
    assert_eq!(charge.bytes(), 0);
    assert_eq!(refused.allocations, 0);

    let (mut probe, sizes) = crate::support::decode::reservations(1 << 20);
    let probed = Program::reporting(
        &declared.binding(),
        &selection,
        shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(Some(0))),
        &mut probe,
    )
    .unwrap();
    let peak = sizes.lock().unwrap().iter().copied().max().unwrap();
    let expected_used = probe.budget().unwrap().limit() - probe.budget().unwrap().remaining();
    drop(probed);
    let mut tight = crate::support::decode::limited(peak - 1);
    assert!(matches!(
        Program::reporting(
            &declared.binding(),
            &selection,
            shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(Some(0))),
            &mut tight,
        ),
        Err(AlignmentError::Decode(DecodeError::InsufficientMemory { requested: _ }))
    ));
    assert_eq!(tight.bytes(), 0);

    let (mut charge, sizes) = crate::support::decode::reservations(peak);
    let (program, compiled) = shukuzo_test_utils::allocations::counted(|| {
        Program::reporting(
            &declared.binding(),
            &selection,
            shukuzo_core::decode::program::declared::Report::Members(&mut |_| Ok(Some(0))),
            &mut charge,
        )
        .unwrap()
    });
    let budget = charge.budget().unwrap();
    let used = budget.limit() - budget.remaining();
    assert_eq!(sizes.lock().unwrap().iter().copied().max().unwrap(), peak);
    assert_eq!(used, expected_used);
    assert_eq!(used + size_of::<Program>() + selection.field().size(), program.retained_bytes());
    assert!(compiled.allocations > 0);
    assert!(usize::try_from(compiled.bytes).unwrap() <= peak);
    drop(program);
    assert_eq!(budget.remaining(), budget.limit());
}

/// Consecutive arms of a variant that no row chose and that share one type are one array of
/// nulls: the 255 mortal arms of an immortal era's batch are one array.
#[test]
fn unchosen_arms_of_one_type_are_one_array() {
    let declared = schema::<Era>();
    let program = declared.program();
    let mut charge = Charge::default();
    let immortal = program
        .decoder(1, &mut charge)
        .unwrap()
        .append(&Era::Immortal.encode(), &mut charge)
        .unwrap()
        .0
        .finish(&mut charge)
        .unwrap();
    let mortal = &immortal.value().as_struct().columns()[1..];
    assert_eq!(mortal.len(), 255);
    assert!(mortal.iter().all(|arm| Arc::ptr_eq(arm, &mortal[0])));
    let mut charge = Charge::default();
    let column = program
        .decoder(1, &mut charge)
        .unwrap()
        .append(&Era::mortal(64, 7).encode(), &mut charge)
        .unwrap()
        .0
        .finish(&mut charge)
        .unwrap();
    let arms = &column.value().as_struct().columns()[1..];
    assert_eq!(arms.len(), 255);
    let chosen = arms.iter().filter(|arm| arm.logical_null_count() == 0).count();
    assert_eq!(chosen, 1);
    // Each run of unchosen mortal arms, before and after the chosen one, is one array.
    let mut distinct: Vec<&arrow::array::ArrayRef> = Vec::new();
    for arm in arms.iter().filter(|arm| arm.logical_null_count() == 1) {
        if !distinct.iter().any(|seen| Arc::ptr_eq(seen, arm)) {
            distinct.push(arm);
        }
    }
    assert_eq!(distinct.len(), 2);
}
