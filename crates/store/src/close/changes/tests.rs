#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index"
)]

use crate::close::changes::storage_batch;
use crate::schema::{FileSchema, Storage};
use arrow::array::{
    Array as _, ArrayRef, AsArray as _, BinaryArray, BooleanArray, RecordBatch, UInt32Array,
};
use arrow::datatypes::{DataType, Field, SchemaRef};
use frame_decode::storage::{StorageHasher, StorageInfo, StorageKeyInfo};
use parity_scale_codec::Encode;
use scale_info::{Registry, TypeInfo, meta_type};
use shukuzo_core::memory::Budget;
use shukuzo_core::merkle::{Entry, StorageBytes};

use std::sync::Arc;

#[test]
fn native_storage_batch_bound_keeps_whole_lists() {
    let mut registry = Registry::new();
    let value_id = registry.register_type(&meta_type::<Vec<u32>>()).id;
    let storage = Arc::new(
        Storage::new(
            ([7; 32], Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()))),
            &StorageInfo {
                keys: Vec::new().into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let rows = [vec![1_u32, 2, 3], Vec::new(), (4..1036).collect()]
        .into_iter()
        .enumerate()
        .map(|(block, value)| {
            crate::file::raw::storage(
                &[],
                block as u32,
                Some(StorageBytes::inline(&value.encode())),
                usize::MAX,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let entry = Entry::Child(Box::default());
    let whole = storage
        .decode_versions(
            &crate::tests::versions(&rows),
            &entry,
            None,
            None,
            None,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let bounded = storage
        .decode_versions(
            &crate::tests::versions(&rows),
            &entry,
            None,
            None,
            core::num::NonZeroUsize::new(1),
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let limit = 8 << 20;
    let budget = Arc::new(Budget::new(limit).unwrap());
    let larger = storage
        .decode_versions(
            &crate::tests::versions(&rows),
            &entry,
            None,
            None,
            core::num::NonZeroUsize::new(4096),
            budget.charge(0).unwrap(),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(whole.iter().any(|batch| batch.num_rows() > 1));
    assert_eq!(whole.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);
    assert!(bounded.iter().all(|batch| batch.num_rows() == 1));
    assert_eq!(larger, whole);
    let fields = whole[0].schema();
    assert_eq!(
        arrow::compute::concat_batches(&fields, &bounded).unwrap(),
        arrow::compute::concat_batches(&fields, &whole).unwrap()
    );
    let column = larger[0].column_by_name("value").unwrap().slice(0, 1);
    drop(larger);
    assert!(budget.remaining() < limit);
    drop(column);
    assert_eq!(budget.remaining(), limit);
}

#[test]
fn declared_schema_maps_refuse_and_release_query_admission() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::collections::BTreeSet;

    let directory = shukuzo_test_utils::directory::scratch();
    let _store =
        crate::store::tests::open(directory.path(), &[shukuzo_test_support::spec::small_genesis()]);
    let limit = Arc::new(AtomicUsize::new(usize::MAX));
    let current = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let budget = Arc::new(
        Budget::with_reservation(1 << 20, {
            let limit = Arc::clone(&limit);
            let current = Arc::clone(&current);
            let peak = Arc::clone(&peak);
            move |bytes| {
                if bytes > limit.load(Ordering::Relaxed) {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
                current.store(bytes, Ordering::Relaxed);
                let _ = peak.fetch_max(bytes, Ordering::Relaxed);
                Ok(())
            }
        })
        .unwrap(),
    );
    let index =
        Entry::Index(scale_info::Path { segments: vec!["admission".to_owned(), "Key".to_owned()] });
    let selected = BTreeSet::from([index.clone()]);
    let capture = || -> Result<_, crate::StoreError> {
        let mut charge = crate::import::charge(Some(&budget), 0)?;
        let mut bodies = Vec::new();
        let mut indices = super::Indices::new();
        let _ = super::slot(&mut indices, &index, &mut charge)?;
        for range in [1..=2, 3..=4] {
            super::record_run(
                &(1..=4),
                range,
                None,
                Some(&selected),
                &mut bodies,
                &mut indices,
                &mut charge,
                Some(&budget),
            )?;
        }
        Ok((bodies, indices, charge))
    };
    let (bodies, indices, charge) = capture().unwrap();
    assert_eq!(bodies.len(), 2);
    assert_eq!(bodies[0].0, 1..=2);
    assert_eq!(bodies[1].0, 3..=4);
    assert!(bodies.iter().all(|(_, signer)| signer.is_none()));
    assert_eq!(indices[&index].len(), 2);
    assert!(indices[&index].iter().all(|(_, sources)| sources.is_none()));
    let retained = charge.bytes();
    let maximum = peak.load(Ordering::Relaxed);
    assert!(retained > 0);
    assert_eq!(current.load(Ordering::Relaxed), retained);
    assert_eq!(budget.remaining(), budget.limit() - retained);
    drop((bodies, indices, charge));
    assert_eq!(current.load(Ordering::Relaxed), 0);
    assert_eq!(budget.remaining(), budget.limit());
    for maximum in [1, retained / 2, maximum - 1] {
        limit.store(maximum, Ordering::Relaxed);
        assert_eq!(capture().err().unwrap().kind(), crate::ErrorKind::Exhausted);
        assert_eq!(current.load(Ordering::Relaxed), 0);
        assert_eq!(budget.remaining(), budget.limit());
    }
    limit.store(usize::MAX, Ordering::Relaxed);
    drop(capture().unwrap());
    assert_eq!(current.load(Ordering::Relaxed), 0);
    assert_eq!(budget.remaining(), budget.limit());
}
#[derive(Encode, TypeInfo)]
enum Choice {
    Last(u32),
    First,
}

#[derive(Encode, TypeInfo)]
enum Node {
    Leaf(u32),
    Branch(Vec<Self>),
}

#[derive(Encode, TypeInfo)]
struct Record {
    phase: Choice,
    event: Node,
}

type Row = (Vec<u8>, u32, Option<Vec<u8>>);

fn produced(
    schema: &FileSchema,
    rows: &[Row],
    order: &[usize],
    partition: usize,
) -> (SchemaRef, Vec<RecordBatch>) {
    let fields = Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new("suffix", DataType::Binary, false),
        Field::new("block", DataType::UInt32, false),
        Field::new("hashed", DataType::Boolean, true),
        Field::new("value", DataType::Binary, true),
    ]));
    let batches: Vec<_> = order
        .chunks(partition)
        .map(|positions| {
            RecordBatch::try_new(
                Arc::clone(&fields),
                vec![
                    Arc::new(BinaryArray::from_iter_values(
                        positions.iter().map(|&row| rows[row].0.as_slice()),
                    )),
                    Arc::new(UInt32Array::from_iter_values(
                        positions.iter().map(|&row| rows[row].1),
                    )),
                    Arc::new(BooleanArray::from_iter(
                        positions.iter().map(|&row| rows[row].2.as_ref().map(|_| false)),
                    )),
                    Arc::new(BinaryArray::from_iter(
                        positions.iter().map(|&row| rows[row].2.as_deref()),
                    )),
                ],
            )
            .unwrap()
        })
        .collect();
    let FileSchema::Storage(storage) = schema else { unreachable!() };
    let fields = storage.fields();
    let mut typed = Vec::new();
    for batch in batches {
        typed.extend(
            storage_batch(batch, storage, None, None, shukuzo_core::memory::Charge::default())
                .unwrap()
                .map(Result::unwrap),
        );
    }
    let batch = arrow::compute::concat_batches(&fields, &typed).unwrap();
    (fields, vec![batch])
}

#[test]
fn typed_rows_are_independent_of_input_batching() {
    let cases = [
        (meta_type::<Choice>(), vec![Choice::First.encode(), Choice::Last(7).encode()]),
        (
            meta_type::<Vec<Choice>>(),
            vec![
                vec![Choice::First, Choice::Last(7), Choice::First].encode(),
                Vec::<Choice>::new().encode(),
            ],
        ),
        (meta_type::<Vec<u8>>(), vec![vec![5_u8, 9, 3].encode(), Vec::<u8>::new().encode()]),
        (
            meta_type::<Vec<Vec<u32>>>(),
            vec![vec![vec![7_u32, 3], vec![]].encode(), vec![vec![9_u32]].encode()],
        ),
        (
            meta_type::<Vec<Node>>(),
            vec![
                vec![Node::Leaf(5), Node::Branch(vec![Node::Leaf(3)])].encode(),
                vec![Node::Branch(vec![Node::Branch(vec![])])].encode(),
            ],
        ),
        (
            meta_type::<Option<Record>>(),
            vec![
                Some(Record { phase: Choice::First, event: Node::Leaf(5) }).encode(),
                Some(Record { phase: Choice::Last(9), event: Node::Branch(vec![]) }).encode(),
                None::<Record>.encode(),
            ],
        ),
    ];
    for (value, values) in cases {
        for key in [meta_type::<u32>(), meta_type::<Node>()] {
            let mut registry = Registry::new();
            let value_id = registry.register_type(&value).id;
            let key_id = registry.register_type(&key).id;

            let schema = FileSchema::Storage(Arc::new(
                Storage::new(
                    (
                        [7; 32],
                        Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into())),
                    ),
                    &StorageInfo {
                        keys: vec![StorageKeyInfo { hasher: StorageHasher::Identity, key_id }]
                            .into(),
                        value_id,
                        default_value: None,
                        use_old_v9_storage_hashers: false,
                    },
                )
                .unwrap(),
            ));
            let rows: Vec<_> = (0..1031_u32)
                .map(|row| {
                    let key = if key == meta_type::<u32>() {
                        (row % 13).encode()
                    } else {
                        Node::Branch(vec![Node::Leaf(row % 13)]).encode()
                    };
                    (
                        key,
                        row / 13,
                        if row % 17 != 0 {
                            Some(values[row as usize % values.len()].clone())
                        } else {
                            None
                        },
                    )
                })
                .collect();
            let ascending: Vec<_> = (0..rows.len()).collect();
            let first = produced(&schema, &rows, &ascending, 1031);
            for partition in [1, 137] {
                let next = produced(&schema, &rows, &ascending, partition);
                assert_eq!(first, next);
            }
            assert!(first.1.iter().any(|batch| batch.num_rows() > 0));
            let FileSchema::Storage(storage) = &schema else { unreachable!() };
            let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
            let native: Vec<_> = rows
                .iter()
                .map(|(key, block, value)| {
                    crate::file::raw::storage(
                        &[&[7; 32][..], key].concat(),
                        *block,
                        value.as_deref().map(StorageBytes::inline),
                        usize::MAX,
                    )
                    .unwrap()
                })
                .collect();
            let foreign = Entry::Main(Entry::of(&[8; 32]).into_owned());
            let _ = storage
                .decode_versions(
                    &crate::tests::versions(&native),
                    &foreign,
                    None,
                    None,
                    None,
                    shukuzo_core::memory::Charge::default(),
                )
                .unwrap_err();
            let views = Arc::new(arrow::datatypes::Schema::new(
                first
                    .0
                    .fields()
                    .iter()
                    .map(|field| shukuzo_core::schema::view(field))
                    .collect::<Vec<_>>(),
            ));
            let expected = RecordBatch::try_new(
                Arc::clone(&views),
                first.1[0]
                    .columns()
                    .iter()
                    .zip(views.fields())
                    .map(|(column, field)| arrow::compute::cast(column, field.data_type()).unwrap())
                    .collect(),
            )
            .unwrap();
            let actual = storage
                .decode_versions(
                    &crate::tests::versions(&native),
                    &entry,
                    None,
                    None,
                    None,
                    shukuzo_core::memory::Charge::default(),
                )
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert_eq!(crate::tests::versions(&native).len(), expected.num_rows());
            drop(native);
            assert_eq!(arrow::compute::concat_batches(&views, &actual).unwrap(), expected);
        }
    }
}

#[test]
fn wide_view_batches_fit_the_buffer_allowance() {
    let fields = (0..256)
        .map(|index| Arc::new(Field::new(format!("field{index}"), DataType::Binary, true)))
        .collect();
    let field = Field::new("value", DataType::Struct(fields), true);
    let fields = Arc::new(arrow::datatypes::Schema::new(vec![field.clone()]));
    let rows = crate::schema::batch_rows(&fields);
    let raw = arrow::array::new_null_array(field.data_type(), rows);
    let view = arrow::compute::cast(&raw, shukuzo_core::schema::view(&field).data_type()).unwrap();
    let allowance = 3 * raw.get_array_memory_size() + 5 * view.get_array_memory_size();
    assert!(rows > 0);
    assert!(
        allowance <= crate::import::BATCH_BYTES,
        "{rows} rows exceed the buffer allowance with {allowance} modeled bytes"
    );
}

#[derive(Encode, TypeInfo)]
struct SelectedRecord {
    kept: u32,
    omitted: Vec<u8>,
}

#[test]
fn selected_storage_fields_preserve_values_and_validate_omitted_bytes() {
    let mut registry = Registry::new();
    let value_id = registry.register_type(&meta_type::<SelectedRecord>()).id;
    let storage = Arc::new(
        Storage::new(
            ([7; 32], Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()))),
            &StorageInfo {
                keys: Vec::new().into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let encoded = SelectedRecord { kept: 7, omitted: vec![9; 65536] }.encode();
    let batch = |encoded: &[u8]| {
        RecordBatch::try_new(
            crate::schema::raw("suffix", "value"),
            vec![
                Arc::new(BinaryArray::from_iter_values([b"".as_slice()])),
                Arc::new(UInt32Array::from(vec![1])),
                Arc::new(BooleanArray::from(vec![Some(false)])),
                Arc::new(BinaryArray::from_iter([Some(encoded)])),
            ],
        )
        .unwrap()
    };
    let fields = storage.fields();
    let value = fields.index_of("value").unwrap();
    let columns: Arc<[usize]> = Arc::from(vec![value]);
    let paths = vec![vec![0]];
    let selected = crate::schema::Selected::storage(&storage, &paths).unwrap();
    let (_, compiled_bytes) = crate::tests::allocated_bytes(|| storage.selected(&[]).unwrap());
    let compiled_allocations = crate::tests::calls();
    let (empty, selected_bytes) =
        crate::tests::allocated_bytes(|| crate::schema::Selected::storage(&storage, &[]).unwrap());
    assert_eq!(crate::tests::calls(), compiled_allocations);
    assert_eq!(selected_bytes, compiled_bytes);
    assert_eq!(empty.field().data_type(), &DataType::Null);
    let (declared, allocations) =
        crate::tests::allocations_of(size_of::<Field>() + 2 * size_of::<usize>(), || {
            storage.selected_fields(Some(&columns), Some(&selected)).unwrap()
        });
    assert_eq!(allocations, 1);
    assert!(declared.field(0).is_nullable());
    let DataType::Struct(members) = declared.field(0).data_type() else {
        panic!("selected storage value")
    };
    assert_eq!(members.len(), 1);
    assert_eq!(members[0].name(), "kept");
    let read = |bytes: &[u8]| {
        let canonical = storage
            .decode_selected_batches(
                batch(bytes),
                Some(&columns[..]),
                Some(&paths),
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
            .collect::<Result<Vec<_>, _>>();
        let rows =
            [crate::file::raw::storage(&[], 1, Some(StorageBytes::inline(bytes)), usize::MAX)
                .unwrap()];
        let native = storage
            .decode_versions(
                &crate::tests::versions(&rows),
                &Entry::Child(Box::default()),
                Some(&columns[..]),
                Some(Arc::new(crate::schema::Selected::storage(&storage, &paths).unwrap())),
                None,
                shukuzo_core::memory::Charge::default(),
            )
            .unwrap()
            .collect::<Result<Vec<_>, _>>();
        assert_eq!(canonical.is_ok(), native.is_ok());
        if let (Ok(canonical), Ok(native)) = (&canonical, &native) {
            assert_eq!(canonical, native);
        }
        native
    };
    let refusal = Arc::new(Budget::new(1).unwrap()).charge(0).unwrap();
    let native =
        [crate::file::raw::storage(&[], 1, Some(StorageBytes::inline(&encoded)), usize::MAX)
            .unwrap()];
    assert_eq!(
        storage
            .decode_versions(
                &crate::tests::versions(&native),
                &Entry::Child(Box::default()),
                Some(&columns[..]),
                Some(Arc::new(crate::schema::Selected::storage(&storage, &paths).unwrap())),
                None,
                refusal
            )
            .and_then(|rows| rows.collect::<Result<Vec<_>, _>>())
            .unwrap_err()
            .kind(),
        crate::ErrorKind::Exhausted
    );
    crate::tests::allocation_slope(
        "history",
        |count| {
            let rows = (0..count as u32)
                .map(|block| {
                    crate::file::raw::storage(
                        &[],
                        block,
                        Some(StorageBytes::inline(&encoded)),
                        usize::MAX,
                    )
                    .unwrap()
                })
                .collect::<Vec<_>>();
            let native_calls = crate::tests::calls();
            crate::probe::tests::clear(crate::probe::Site::ChangesDecoded);
            let batches = storage
                .decode_versions(
                    &crate::tests::versions(&rows),
                    &Entry::Child(Box::default()),
                    None,
                    None,
                    None,
                    shukuzo_core::memory::Charge::default(),
                )
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            (
                (batches, crate::probe::tests::counted(crate::probe::Site::ChangesDecoded)),
                native_calls,
            )
        },
        |count, (batches, decodes)| {
            assert_eq!(*decodes, count);
            assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), count);
        },
    );
    let decoded = read(&encoded).unwrap();
    assert_eq!(decoded.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let values = decoded[0].column(0).as_struct();
    assert_eq!(values.num_columns(), 1);
    assert_eq!(values.column_names(), vec!["kept"]);
    assert_eq!(values.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(0), 7);
    let _ = read(&encoded[..encoded.len() - 1]).unwrap_err();
    let mut trailing = encoded.clone();
    trailing.push(0);
    let _ = read(&trailing).unwrap_err();
}

/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(Encode, TypeInfo)]
enum SelectedCall {
    Example(ExampleCall),
}

#[derive(Encode, TypeInfo)]
enum ExampleCall {
    First(u32),
    Other(Vec<u8>),
}

#[test]
fn selected_extrinsic_bridge_preserves_envelopes_and_omits_call_fields() {
    type Extrinsic = sp_runtime::generic::UncheckedExtrinsic<
        sp_core::crypto::AccountId32,
        SelectedCall,
        sp_runtime::MultiSignature,
        (),
    >;
    let mut registry = Registry::new();
    let id = registry.register_type(&meta_type::<Extrinsic>()).id;
    let mut metadata = shukuzo_test_support::runtime::registry_metadata(registry.into());
    let frame_metadata::RuntimeMetadata::V14(native) = &mut metadata.1 else {
        panic!("V14 metadata")
    };
    native.extrinsic.ty = id.into();
    let table = Arc::new(
        shukuzo_core::extrinsic::table::Table::try_new(Arc::new(metadata), &[0; 32])
            .unwrap()
            .unwrap(),
    );
    let (_, compiled_bytes) = crate::tests::allocated_bytes(|| table.selection(&[]).unwrap());
    let compiled_allocations = crate::tests::calls();
    let (empty, selected_bytes) =
        crate::tests::allocated_bytes(|| crate::schema::Selected::extrinsics(&table, &[]).unwrap());
    assert_eq!(crate::tests::calls(), compiled_allocations);
    assert_eq!(selected_bytes, compiled_bytes);
    assert_eq!(empty.field().data_type(), &DataType::Null);
    let mut bare = vec![4];
    bare.extend(SelectedCall::Example(ExampleCall::Other(vec![5; 256])).encode());
    let bare = bare.encode();
    let mut signed = vec![132];
    signed.extend([7_u8; 32].encode());
    signed.push(0);
    signed.extend([9_u8; 64]);
    signed.extend(SelectedCall::Example(ExampleCall::First(17)).encode());
    let signed = signed.encode();
    let raw = RecordBatch::try_new(
        crate::schema::bodies(None),
        vec![
            Arc::new(UInt32Array::from(vec![Some(0), Some(1), None])),
            Arc::new(UInt32Array::from(vec![1, 1, 2])),
            Arc::new(BooleanArray::from(vec![Some(false), Some(false), None])),
            Arc::new(BinaryArray::from_iter([
                Some(bare.as_slice()),
                Some(signed.as_slice()),
                None,
            ])),
        ],
    )
    .unwrap();
    let full = decode_extrinsics(&raw, &table, None, None);
    let selected =
        decode_extrinsics(&raw, &table, Some(vec![1, 0, 3]), Some(vec![vec![0], vec![1]]));
    assert_eq!(selected.len(), 1);
    let selected = &selected[0];
    assert_eq!(selected.schema().field(0).name(), "block");
    assert_eq!(selected.schema().field(1).name(), "index");
    assert_eq!(selected.schema().field(2).name(), "value");
    assert_eq!(selected.column(0).to_data(), full[0].column(1).to_data());
    assert_eq!(selected.column(1).to_data(), full[0].column(0).to_data());
    let value = selected.column(2).as_struct();
    let complete = full[0].column(3).as_struct();
    assert_eq!(value.column_names(), vec!["preamble", "address"]);
    assert_eq!(value.column(0).to_data(), complete.column(0).to_data());
    assert_eq!(value.column(1).to_data(), complete.column(1).to_data());
    assert_eq!(value.nulls(), complete.nulls());
    let envelope = decode_extrinsics(&raw, &table, Some(vec![1]), None);
    assert_eq!(envelope[0].num_columns(), 1);
    assert_eq!(envelope[0].column(0).to_data(), full[0].column(1).to_data());
    native_body_projection(&table, &bare, &signed, selected);
}

#[track_caller]
fn decode_extrinsics(
    raw: &RecordBatch,
    table: &Arc<shukuzo_core::extrinsic::table::Table>,
    columns: Option<Vec<usize>>,
    paths: Option<Vec<Vec<usize>>>,
) -> Vec<RecordBatch> {
    crate::schema::decode_extrinsics_selected(
        raw.clone(),
        table,
        columns.map(Arc::from),
        paths.map(|paths| Arc::new(crate::schema::Selected::extrinsics(table, &paths).unwrap())),
        shukuzo_core::memory::Charge::default(),
    )
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap()
}

fn native_body_projection(
    table: &Arc<shukuzo_core::extrinsic::table::Table>,
    bare: &[u8],
    signed: &[u8],
    selected: &RecordBatch,
) {
    use crate::file::Row;
    use crate::import::Empty;

    let paths = [vec![0], vec![1]];
    let value = Arc::new(crate::schema::Selected::extrinsics(table, &paths).unwrap());
    let projection = crate::schema::body_projection(
        table,
        Some(Arc::from([1, 0, 3])),
        Some(value),
        shukuzo_core::memory::Charge::default(),
    )
    .unwrap();
    let mut body = vec![1];
    body.extend(parity_scale_codec::Compact(2_u32).encode());
    body.extend_from_slice(bare);
    body.extend_from_slice(signed);
    let row = Row::new(&1_u32.to_be_bytes(), 1, &body, usize::MAX).unwrap();
    let marker = Row::new(&2_u32.to_be_bytes(), 2, &[1, 0], usize::MAX).unwrap();
    let actual = projection
        .versions(
            &crate::tests::bodies(&[row.clone(), marker]),
            Empty::Include,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(actual.as_slice(), core::slice::from_ref(selected));

    let budget = Arc::new(Budget::new(1).unwrap());
    let rows = [row];
    let versions = crate::tests::bodies(&rows);
    let refused = projection.versions(&versions, Empty::Exclude, budget.charge(0).unwrap());
    assert_eq!(refused.unwrap_err().kind(), crate::ErrorKind::Exhausted);
    assert_eq!(budget.remaining(), 1);

    body.push(0);
    let malformed = Row::new(&1_u32.to_be_bytes(), 1, &body, usize::MAX).unwrap();
    let error = projection
        .versions(
            &crate::tests::bodies(&[malformed]),
            Empty::Exclude,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap_err();
    assert!(matches!(error, crate::StoreError::MalformedBody), "{error:?}");
}

#[test]
fn typed_storage_rows_match_their_literal_envelopes() {
    let mut registry = Registry::new();
    let key_id = registry.register_type(&meta_type::<u32>()).id;
    let value_id = registry.register_type(&meta_type::<Vec<u32>>()).id;
    let storage = Arc::new(
        Storage::new(
            ([7; 32], Arc::new(shukuzo_test_support::runtime::registry_metadata(registry.into()))),
            &StorageInfo {
                keys: vec![StorageKeyInfo { hasher: StorageHasher::Identity, key_id }].into(),
                value_id,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let keys = [11_u32, 22, 33, 44].map(|key| key.encode());
    let blocks = [7_u32, 11, 13, 17];
    let hashed = [Some(false), Some(true), None, Some(false)];
    let values = [
        Some(vec![101_u32, 102].encode()),
        Some(vec![201_u32].encode()),
        None,
        Some(Vec::<u32>::new().encode()),
    ];
    let raw = RecordBatch::try_new(
        crate::schema::raw("suffix", "value"),
        vec![
            Arc::new(BinaryArray::from_iter_values(keys.iter().map(Vec::as_slice))),
            Arc::new(UInt32Array::from(blocks.to_vec())),
            Arc::new(BooleanArray::from(hashed.to_vec())),
            Arc::new(BinaryArray::from_iter(values.iter().map(Option::as_deref))),
        ],
    )
    .unwrap();
    let fields = storage.fields();
    assert_eq!(
        fields.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(),
        ["key_0", "block", "hashed", "value"]
    );
    let DataType::List(item) = fields.field(3).data_type() else {
        panic!("the whole storage value is a list");
    };
    let list = arrow::array::ListArray::new(
        Arc::clone(item),
        arrow::buffer::OffsetBuffer::new(vec![0, 2, 3, 3, 3].into()),
        Arc::new(UInt32Array::from(vec![101, 102, 201])),
        Some(arrow::buffer::NullBuffer::from(vec![true, true, false, true])),
    );
    let expected = RecordBatch::try_new(
        Arc::clone(&fields),
        vec![
            Arc::new(UInt32Array::from(vec![11, 22, 33, 44])),
            Arc::new(UInt32Array::from(blocks.to_vec())),
            Arc::new(BooleanArray::from(hashed.to_vec())),
            Arc::new(list),
        ],
    )
    .unwrap();
    let batches = storage_batch(raw, &storage, None, None, shukuzo_core::memory::Charge::default())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(arrow::compute::concat_batches(&fields, &batches).unwrap(), expected);
    let native = (0..keys.len())
        .map(|index| {
            crate::file::raw::storage(
                &[&[7; 32][..], keys[index].as_slice()].concat(),
                blocks[index],
                hashed[index]
                    .zip(values[index].as_deref())
                    .map(|(hashed, bytes)| StorageBytes { hashed, bytes }),
                usize::MAX,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let entry = Entry::Main(Entry::of(&[7; 32]).into_owned());
    let batches = storage
        .decode_versions(
            &crate::tests::versions(&native),
            &entry,
            None,
            None,
            None,
            shukuzo_core::memory::Charge::default(),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(arrow::compute::concat_batches(&fields, &batches).unwrap(), expected);
}

#[test]
fn raw_batch_decoders_refuse_invalid_schemas_and_nulls() {
    type Extrinsic = sp_runtime::generic::UncheckedExtrinsic<
        sp_core::crypto::AccountId32,
        SelectedCall,
        sp_runtime::MultiSignature,
        (),
    >;
    let mut registry = Registry::new();
    let scalar = registry.register_type(&meta_type::<u32>()).id;
    let extrinsic = registry.register_type(&meta_type::<Extrinsic>()).id;
    let mut metadata = shukuzo_test_support::runtime::registry_metadata(registry.into());
    let frame_metadata::RuntimeMetadata::V14(native) = &mut metadata.1 else {
        panic!("V14 metadata")
    };
    native.extrinsic.ty = extrinsic.into();
    let metadata = Arc::new(metadata);
    let storage = Arc::new(
        Storage::new(
            ([7; 32], Arc::clone(&metadata)),
            &StorageInfo {
                keys: vec![StorageKeyInfo { hasher: StorageHasher::Identity, key_id: scalar }]
                    .into(),
                value_id: scalar,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        )
        .unwrap(),
    );
    let key = 7_u32.encode();
    let value = 9_u32.encode();
    let columns: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from_iter_values([key.as_slice()])),
        Arc::new(UInt32Array::from(vec![1])),
        Arc::new(BooleanArray::from(vec![Some(false)])),
        Arc::new(BinaryArray::from_iter([Some(value.as_slice())])),
    ];
    let raw = RecordBatch::try_new(crate::schema::raw("suffix", "value"), columns.clone()).unwrap();
    let decoded = storage
        .decode_batches(raw, shukuzo_core::memory::Charge::default())
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(decoded.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    assert_eq!(
        decoded[0]
            .column_by_name("value")
            .unwrap()
            .as_primitive::<arrow::datatypes::UInt32Type>()
            .value(0),
        9
    );
    let refuse = |columns: Vec<ArrayRef>| {
        let names = ["suffix", "block", "hashed", "value", "extra"];
        let fields = columns
            .iter()
            .enumerate()
            .map(|(index, array)| Field::new(names[index], array.data_type().clone(), true))
            .collect::<Vec<_>>();
        let batch =
            RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(fields)), columns).unwrap();
        let error =
            storage.decode_batches(batch, shukuzo_core::memory::Charge::default()).err().unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert!(matches!(error, crate::StoreError::InvalidColumns), "{error:?}");
    };
    refuse(columns[..3].to_vec());
    let mut extra = columns.clone();
    extra.push(Arc::new(UInt32Array::from(vec![0])));
    refuse(extra);
    for index in 0..4 {
        let mut altered = columns.clone();
        altered[index] = Arc::new(arrow::array::UInt64Array::from(vec![0]));
        refuse(altered);
    }
    let nulls: [(usize, ArrayRef); 4] = [
        (0, Arc::new(BinaryArray::from(vec![None::<&[u8]>]))),
        (1, Arc::new(UInt32Array::from(vec![None]))),
        (2, Arc::new(BooleanArray::from(vec![None]))),
        (3, Arc::new(BinaryArray::from(vec![None::<&[u8]>]))),
    ];
    for (index, array) in nulls {
        let mut altered = columns.clone();
        altered[index] = array;
        refuse(altered);
    }

    let table = Arc::new(
        shukuzo_core::extrinsic::table::Table::try_new(metadata, &[7; 32]).unwrap().unwrap(),
    );
    let mut bare = vec![4];
    bare.extend(SelectedCall::Example(ExampleCall::First(17)).encode());
    let bare = bare.encode();
    let bodies = crate::schema::bodies(None);
    let raw = RecordBatch::try_new(
        Arc::clone(&bodies),
        vec![
            Arc::new(UInt32Array::from(vec![Some(0)])),
            Arc::new(UInt32Array::from(vec![1])),
            Arc::new(BooleanArray::from(vec![Some(false)])),
            Arc::new(BinaryArray::from_iter_values([bare.as_slice()])),
        ],
    )
    .unwrap();
    let decoded = crate::schema::decode_extrinsics_selected(
        raw,
        &table,
        None,
        None,
        shukuzo_core::memory::Charge::default(),
    )
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .unwrap();
    assert_eq!(decoded.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let mut schemas = Vec::new();
    let mut fields = bodies.fields().to_vec();
    let _ = fields.pop();
    schemas.push(fields);
    let mut fields = bodies.fields().to_vec();
    fields.push(Arc::new(Field::new("extra", DataType::UInt32, false)));
    schemas.push(fields);
    for field in [
        Field::new("position", DataType::UInt32, true),
        Field::new("index", DataType::Binary, true),
        Field::new("index", DataType::UInt32, false),
    ] {
        let mut fields = bodies.fields().to_vec();
        fields[0] = Arc::new(field);
        schemas.push(fields);
    }
    let mut fields = bodies.fields().to_vec();
    fields.swap(0, 1);
    schemas.push(fields);
    for fields in schemas {
        let raw = RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::new(fields)));
        let error = crate::schema::decode_extrinsics_selected(
            raw,
            &table,
            None,
            None,
            shukuzo_core::memory::Charge::default(),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), crate::ErrorKind::Source);
        assert!(matches!(error, crate::StoreError::InvalidColumns), "{error:?}");
    }
}
