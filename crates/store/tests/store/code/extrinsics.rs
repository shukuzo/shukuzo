use std::collections::BTreeMap;

use arrow::array::{Array as _, AsArray as _, RecordBatch};
use arrow::datatypes::DataType;
use frame_metadata::{v15, v16};
use parity_scale_codec::{Compact, Decode as _, Encode};
use scale_info::MetaType;
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Kind;
use shukuzo_store::import::{Direction, Occurrence};
use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, Store};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::{StateVersion, well_known_keys};

use crate::code::written;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod shapes;

pub(crate) use shapes::{Call, ExampleCall};

pub(crate) fn runtime(spec: u32, system_version: u8, call: MetaType) -> Vec<u8> {
    let unit = scale_info::meta_type::<()>();
    let metadata = v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: scale_info::meta_type::<MultiAddress<AccountId32, u32>>(),
            signature_ty: scale_info::meta_type::<[u8; 64]>(),
            call_ty: call,
            transaction_extensions_by_version: BTreeMap::from([(0, vec![Compact(0)])]),
            transaction_extensions: vec![v16::TransactionExtensionMetadata {
                identifier: "Sequence",
                ty: scale_info::meta_type::<u16>(),
                implicit: unit,
            }],
        },
        Vec::new(),
        v15::OuterEnums { call_enum_ty: call, event_enum_ty: unit, error_enum_ty: unit },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    crate::code::metadata_code(spec, system_version, metadata.into())
}

pub(crate) fn bare<T: Encode>(call: Call<T>) -> OpaqueExtrinsic {
    let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
    bytes.extend(call.encode());
    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
}

fn identity(code: &[u8]) -> String {
    let metadata = Code::try_new(code, &shukuzo_test_support::runtime::executor())
        .unwrap()
        .metadata()
        .unwrap();
    hex::encode(metadata.identity())
}

fn body_changes(store: &Store, bytes: &[u8], blocks: core::ops::RangeInclusive<u32>) -> Vec<u8> {
    let shukuzo_store::file::ReadFile { kind, range: _, mut rows, charge: _charge } =
        crate::code::read_file(store, bytes);
    rows.retain(|row| blocks.contains(&row.block));
    crate::code::write_file(store, &kind, &shukuzo_store::file::Range::Changes(blocks), &rows)
}

fn decoded_call_value_bytes(batch: &RecordBatch, row: usize) -> Vec<u8> {
    let value = batch.column(3).as_struct();
    assert!(value.is_valid(row));
    let call = value.column_by_name("call").unwrap().as_struct();
    assert!(call.is_valid(row));
    assert_eq!(call.column_by_name("pallet").unwrap().as_string_view().value(row), "Example");
    call.column_by_name("encoded").unwrap().as_binary_view().value(row).to_vec()
}

#[test]
fn typed_body_reads_follow_execution_metadata() {
    let old = runtime(1, 1, scale_info::meta_type::<Call<u32>>());
    let pending = runtime(2, 2, scale_info::meta_type::<Call<u64>>());
    let substitute = runtime(2, 2, scale_info::meta_type::<Call<u16>>());
    let later = runtime(3, 3, scale_info::meta_type::<Call<u8>>());
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), pending.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), pending.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), later)]),
    ];
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(7_u32)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(11_u16)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(13_u16)))]),
    ];
    // reason: bootstrapped at 4093, the store closes the file range's last two blocks.
    let (_source_directory, source, headers, mut authority, document) =
        crate::code::history_with_bodies(
            &states,
            4093,
            json!({"4094": format!("0x{}", hex::encode(&substitute))}),
            &bodies,
        );
    let snapshots = [well_known_keys::CODE].map(|key| {
        crate::code::file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Snapshot(Entry::Main(
                Entry::of(key).into_owned(),
            ))),
            4093,
        )
        .unwrap()
    });
    let mut merkle = vec![(headers[0].clone(), source.state().unwrap().merkle().unwrap().clone())];
    for index in 1..states.len() {
        crate::code::advance_body(
            &source,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            &bodies[index].1,
        );
        merkle.push((headers[index].clone(), source.state().unwrap().merkle().unwrap().clone()));
    }
    let finalized = headers
        .iter()
        .map(|header| {
            source
                .finalized(Some(&sp_runtime::generic::BlockId::Number(header.number)))
                .unwrap()
                .unwrap()
        })
        .collect::<Vec<_>>();
    let proven = shukuzo_store::verify::merkle_values(
        merkle,
        finalized.last().unwrap(),
        crate::budget().charge(0).unwrap(),
    )
    .unwrap();
    let code = [well_known_keys::CODE].map(|key| {
        crate::code::file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(key).into_owned(),
            ))),
            4094,
        )
        .unwrap()
    });
    let combined = crate::code::file(
        &source,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)),
        4094,
    )
    .unwrap();
    check(&source, combined.clone(), false, &headers[1..3], &bodies[1..3]);
    let shukuzo_store::file::ReadFile { kind, range, rows, charge: _charge } =
        crate::code::read_file(&source, &combined);
    assert_eq!(range, shukuzo_store::file::Range::Changes(4094..=4095));
    let old_rows = rows.iter().filter(|row| row.block == 4094).cloned().collect::<Vec<_>>();
    let new_rows = rows.iter().filter(|row| row.block == 4095).cloned().collect::<Vec<_>>();
    assert_eq!(old_rows.len() + new_rows.len(), rows.len());
    assert!(!old_rows.is_empty() && !new_rows.is_empty());
    let old_file = crate::code::write_file(
        &source,
        &kind,
        &shukuzo_store::file::Range::Changes(4094..=4094),
        &old_rows,
    );
    let new_file = crate::code::write_file(
        &source,
        &kind,
        &shukuzo_store::file::Range::Changes(4095..=4095),
        &new_rows,
    );
    let directory = shukuzo_test_utils::directory::scratch();
    let target = written::receiver(directory.path(), &document);
    // reason: the receiver executes none of these blocks: it warps to 4096, whose code is neither
    // runtime the reads below it use, and backfills the headers below, so the typed rows can only
    // come from the files it receives.
    crate::support::gap::warp(
        &target,
        &headers,
        &states[3],
        StateVersion::V1,
        &bodies.iter().map(|(_, body)| body.clone()).collect::<Vec<_>>(),
    );
    let at = headers[3].number;
    let budget = crate::budget();
    let history = target
        .read_view()
        .lookup_history(&finalized[3], &Entry::Extrinsics, Occurrence::Hashes, at..=at, &budget)
        .unwrap();
    let (index, _) = target
        .prepare_lookup(
            history.into(),
            Entry::Extrinsics,
            Occurrence::Hashes,
            at..=at,
            Direction::Forward,
            &budget,
        )
        .unwrap();
    let hash = sp_core::hashing::blake2_256(&bodies[3].1[0].encode());
    let prefix = Occurrence::hash_prefix(&hash).as_slice();
    let admit = crate::admission();
    let mut rows =
        index.cursor_in(at..=at, &prefix.encode(), Direction::Forward, 1, &admit).unwrap();
    let (row, _held) = rows.advance(&index, &admit).unwrap().unwrap();
    let expected = (prefix, Entry::Extrinsics, Compact(0_u32).encode()).encode();
    assert_eq!((row.block, row.key()), (at, expected.as_slice()));
    for bytes in snapshots.iter().chain(&code) {
        let _ = written::storage(&source, &target, bytes, &proven).unwrap();
    }
    assert_ne!(identity(&substitute), identity(&pending));
    for (bytes, range) in
        [(&old_file, 4094..=4094), (&new_file, 4095..=4095), (&combined, 4094..=4095)]
    {
        let imported = written::storage(&source, &target, bytes, &proven).unwrap();
        assert_eq!(imported.range(), range.clone());
        let decoded = crate::code::typed_batches(&source, &imported).unwrap();
        let mut seen = BTreeMap::new();
        for batch in decoded {
            let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
            for row in 0..batch.num_rows() {
                let block = blocks.value(row);
                let call_bytes = decoded_call_value_bytes(&batch, row);
                let expected = if block == 4094 {
                    Call::Example(ExampleCall::Value(7_u32)).encode()
                } else {
                    Call::Example(ExampleCall::Value(11_u16)).encode()
                };
                assert_eq!(call_bytes, expected, "block {block}");
                assert!(seen.insert(block, call_bytes).is_none());
            }
        }
        assert_eq!(seen.keys().copied().collect::<Vec<_>>(), range.collect::<Vec<_>>());
    }
}

fn check(
    store: &std::sync::Arc<Store>,
    bytes: Vec<u8>,
    typed: bool,
    headers: &[Header],
    bodies: &[(StateVersion, Vec<OpaqueExtrinsic>)],
) {
    assert_eq!(headers.len(), bodies.len());
    let shukuzo_store::file::ReadFile { kind: _, range, rows, charge: _charge } =
        crate::code::read_file(store, &bytes);
    assert_eq!(
        match range {
            shukuzo_store::file::Range::Snapshot(block) => block..=block,
            shukuzo_store::file::Range::Changes(blocks)
            | shukuzo_store::file::Range::Segment(blocks) => blocks,
        },
        headers[0].number..=headers.last().unwrap().number
    );
    assert!(
        rows.windows(2).all(|pair| (pair[0].key(), pair[0].block) < (pair[1].key(), pair[1].block))
    );
    if typed {
        let decoded = crate::code::typed_rows(store, &Entry::Extrinsics, rows.clone()).unwrap();
        for batch in &decoded {
            assert!(matches!(batch.schema().field(3).data_type(), DataType::Struct(_)));
            let indices = batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
            let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
            let hashed = batch.column(2).as_boolean();
            let values = batch.column(3).as_struct();
            for row in 0..batch.num_rows() {
                if indices.is_null(row) {
                    assert!(!hashed.value(row));
                    assert!(values.is_null(row));
                    continue;
                }
                let number = blocks.value(row);
                let position = headers.iter().position(|header| header.number == number).unwrap();
                let original = bodies[position].1[indices.value(row) as usize].encode();
                let payload = Vec::<u8>::decode(&mut original.as_slice()).unwrap();
                assert_eq!(
                    values
                        .column_by_name("preamble")
                        .unwrap()
                        .as_primitive::<arrow::datatypes::UInt8Type>()
                        .value(row),
                    payload[0]
                );
                let call = values.column_by_name("call").unwrap().as_struct();
                assert_eq!(
                    call.column_by_name("pallet").unwrap().as_string_view().value(row),
                    "Example"
                );
                let encoded = call.column_by_name("encoded").unwrap().as_binary_view().value(row);
                assert!(payload.ends_with(encoded));
            }
        }
    }
    let mut reader = Vec::new();
    for rows in rows.chunks(513) {
        reader.push(
            shukuzo_store::import::batch(
                &Entry::Extrinsics,
                &crate::code::versions(&Entry::Extrinsics, rows).unwrap(),
                shukuzo_store::import::Keys::Suffix,
                shukuzo_store::import::Empty::Include,
            )
            .unwrap(),
        );
    }
    let mut actual = BTreeMap::<u32, BTreeMap<u32, Vec<u8>>>::new();
    for batch in reader {
        assert_eq!(batch.schema().field(3).data_type(), &DataType::Binary);
        let indices = batch.column(0).as_primitive::<arrow::datatypes::UInt32Type>();
        let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        let hashed = batch.column(2).as_boolean();
        for row in 0..batch.num_rows() {
            let number = blocks.value(row);
            let values = actual.entry(number).or_default();
            if indices.is_null(row) {
                assert!(!hashed.value(row));
                assert!(batch.column(3).is_null(row));
                continue;
            }
            let position = headers.iter().position(|header| header.number == number).unwrap();
            let encoded = batch.column(3).as_binary::<i32>().value(row).to_vec();
            assert_eq!(
                hashed.value(row),
                bodies[position]
                    .0
                    .state_value_threshold()
                    .is_some_and(|threshold| encoded.len() >= threshold as usize)
            );
            assert!(values.insert(indices.value(row), encoded).is_none());
        }
    }
    for (header, (version, body)) in headers.iter().zip(bodies) {
        let indexed = actual.remove(&header.number).unwrap();
        assert_eq!(
            indexed.keys().copied().collect::<Vec<_>>(),
            (0..body.len() as u32).collect::<Vec<_>>()
        );
        let values: Vec<_> = indexed.into_values().collect();
        assert_eq!(values, body.iter().map(Encode::encode).collect::<Vec<_>>());
        assert_eq!(BlakeTwo256::ordered_trie_root(values, *version), header.extrinsics_root);
    }
    assert!(actual.is_empty());
}

#[test]
fn typed_extrinsic_files_preserve_bodies() {
    let old = runtime(1, 1, scale_info::meta_type::<Call<u32>>());
    let new = runtime(2, 2, scale_info::meta_type::<Call<u32>>());
    let mut signed = Preamble::<_, _, _>::Signed(
        MultiAddress::<AccountId32, u32>::Id(AccountId32::new([7; 32])),
        [11_u8; 64],
        13_u16,
    )
    .encode();
    signed.extend(
        Call::Example(ExampleCall::Nested(vec![
            Call::Example(ExampleCall::Value(17_u32)),
            Call::Example(ExampleCall::Nested(vec![Call::Example(ExampleCall::Empty)])),
        ]))
        .encode(),
    );
    let mut general = Preamble::<(), (), _>::General(0, 19_u16).encode();
    general.extend(Call::Example(ExampleCall::Value(23_u32)).encode());
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(29_u32)))]),
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&signed)).unwrap()]),
        (
            StateVersion::V1,
            vec![
                OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&general)).unwrap(),
                bare(Call::<u32>::Example(ExampleCall::Empty)),
            ],
        ),
    ];
    let states = (0..bodies.len())
        .map(|index| {
            BTreeMap::from([(
                well_known_keys::CODE.to_vec(),
                if index < 3 { old.clone() } else { new.clone() },
            )])
        })
        .collect::<Vec<_>>();
    // Bootstrapped at 4091 and 4092, stores close bodies from 4092 and 4093 through 4095.
    let (_directory, source, headers, mut authority, document) =
        crate::code::history_with_bodies(&states, 4091, json!({}), &bodies);
    for index in 1..states.len() {
        crate::code::advance_body(
            &source,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            &bodies[index].1,
        );
    }
    crate::code::settle(&source).unwrap();
    assert_eq!(identity(&old), identity(&new));
    for (at, kind, blocks) in [
        (0, Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)), 1..=4),
        (1, Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)), 2..=4),
        (0, Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)), 4..=4),
    ] {
        let from = if blocks == (4..=4) { 1 } else { *blocks.start() };
        let bytes = crate::code::closed_file(
            &document,
            &headers,
            &states,
            &bodies,
            at,
            &kind,
            headers[from].number,
        );
        let bytes = body_changes(
            &source,
            &bytes,
            headers[*blocks.start()].number..=headers[*blocks.end()].number,
        );
        check(&source, bytes, true, &headers[blocks.clone()], &bodies[blocks]);
    }
}

#[test]
fn typed_body_read_rejects_invalid_extrinsic() {
    let code = runtime(1, 1, scale_info::meta_type::<Call<u32>>());
    let states = vec![BTreeMap::from([(well_known_keys::CODE.to_vec(), code.clone())]); 4];
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (
            StateVersion::V0,
            (0..1100).map(|value| bare(Call::Example(ExampleCall::Value(value as u32)))).collect(),
        ),
        (
            StateVersion::V0,
            vec![
                bare(Call::<u32>::Example(ExampleCall::Empty)),
                OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&vec![255])).unwrap(),
                bare(Call::Example(ExampleCall::Value(31_u32))),
            ],
        ),
        (
            StateVersion::V0,
            vec![bare(Call::Example(ExampleCall::Nested(vec![Call::Example(
                ExampleCall::Value(37_u32),
            )])))],
        ),
    ];
    let first = crate::code::first_before_file_end(states.len());
    let states = crate::code::through_file_range(&states, first);
    let bodies = crate::code::bodies_through_file_range(&bodies, first);
    let (_directory, store, headers, mut authority, _document) =
        crate::code::history_with_bodies(&states, first, json!({}), &bodies);
    for index in 1..states.len() {
        crate::code::advance_body(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            &bodies[index].1,
        );
    }
    crate::code::settle(&store).unwrap();
    let bytes = crate::code::file(
        &store,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)),
        headers[1].number,
    )
    .unwrap();
    check(&store, bytes.clone(), false, &headers[1..], &bodies[1..]);
    let shukuzo_store::file::ReadFile { kind: _, range: _, rows, charge: _charge } =
        crate::code::read_file(&store, &bytes);
    assert!(matches!(
        crate::code::typed_rows(&store, &Entry::Extrinsics, rows),
        Err(ref error) if error.kind() == ErrorKind::Source
    ));
}

#[test]
fn extrinsic_files_cross_execution_schema_ranges() {
    let old = runtime(1, 1, scale_info::meta_type::<Call<u32>>());
    let pending = runtime(2, 2, scale_info::meta_type::<Call<u64>>());
    let substitute = runtime(2, 2, scale_info::meta_type::<Call<u16>>());
    let new = runtime(3, 2, scale_info::meta_type::<Call<Compact<u32>>>());
    let states = vec![
        BTreeMap::from([(well_known_keys::CODE.to_vec(), old.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), pending)]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
        BTreeMap::from([(well_known_keys::CODE.to_vec(), new.clone())]),
    ];
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(41_u32)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(43_u16)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(Compact(47_u32))))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(Compact(53_u32))))]),
    ];
    let (_directory, store, headers, mut authority, _document) = crate::code::history_with_bodies(
        &states,
        4091,
        json!({"4092": format!("0x{}", hex::encode(&substitute))}),
        &bodies,
    );
    for index in 1..states.len() {
        crate::code::advance_body(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            &bodies[index].1,
        );
    }
    let kind = Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics));
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4093..=4095)))
    }
    .unwrap();
    let bytes = crate::code::file(&store, &kind, 4092).unwrap();
    check(&store, bytes.clone(), true, &headers[1..], &bodies[1..]);
    let changes = store.changes(&kind, 4092).unwrap();
    let mut actual = BTreeMap::new();
    for batch in crate::code::typed_batches(&store, &changes).unwrap() {
        let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        for row in 0..batch.num_rows() {
            let number = blocks.value(row);
            let call = decoded_call_value_bytes(&batch, row);
            assert!(actual.insert(number, call).is_none());
        }
    }
    assert_eq!(
        actual,
        BTreeMap::from([
            (4092, Call::Example(ExampleCall::Value(41_u32)).encode()),
            (4093, Call::Example(ExampleCall::Value(43_u16)).encode()),
            (4094, Call::Example(ExampleCall::Value(Compact(47_u32))).encode()),
            (4095, Call::Example(ExampleCall::Value(Compact(53_u32))).encode()),
        ])
    );
}
