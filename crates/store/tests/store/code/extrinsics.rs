use core::assert_matches;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{Array, AsArray as _, RecordBatch};
use arrow::datatypes::DataType;
use frame_metadata::{v15, v16};
use parity_scale_codec::{Compact, Decode as _, Encode};
use scale_info::{MetaType, meta_type};
use serde_json::json;
use shukuzo_core::block::Header;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::merkle::Entry;
use shukuzo_store::file::Kind;
use shukuzo_store::runtime::Code;
use shukuzo_store::{ErrorKind, Store, StoreError};
use sp_core::crypto::AccountId32;
use sp_runtime::generic::Preamble;
use sp_runtime::traits::{BlakeTwo256, Hash as _};
use sp_runtime::{MultiAddress, OpaqueExtrinsic};
use sp_storage::StateVersion;
use sp_storage::well_known_keys::CODE;

use crate::code::{advance_body, file, history_with_bodies, metadata_code, written};
use shukuzo_test_support::runtime::executor;

#[expect(trivial_numeric_casts, reason = "the derived encoder casts each variant index")]
mod shapes;

pub(crate) use shapes::{Call, ExampleCall};

pub(crate) fn runtime(spec: u32, system_version: u8, call: MetaType) -> Vec<u8> {
    let unit = meta_type::<()>();
    let metadata = v16::RuntimeMetadataV16::new(
        Vec::new(),
        v16::ExtrinsicMetadata {
            versions: vec![4, 5],
            address_ty: meta_type::<MultiAddress<AccountId32, u32>>(),
            signature_ty: meta_type::<[u8; 64]>(),
            call_ty: call,
            transaction_extensions_by_version: BTreeMap::from([(0, vec![Compact(0)])]),
            transaction_extensions: vec![v16::TransactionExtensionMetadata {
                identifier: "Sequence",
                ty: meta_type::<u16>(),
                implicit: unit,
            }],
        },
        Vec::new(),
        v15::OuterEnums { call_enum_ty: call, event_enum_ty: unit, error_enum_ty: unit },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    metadata_code(spec, system_version, metadata.into())
}

pub(crate) fn mapping(code: &[u8]) -> (Arc<Table>, String) {
    let metadata = Code::new(code, &executor()).unwrap().metadata().unwrap();
    let table = Table::new(Arc::clone(metadata.original()), &metadata.identity()).unwrap().unwrap();
    (Arc::new(table), hex::encode(sp_crypto_hashing::blake2_256(&metadata.original().encode())))
}

pub(crate) fn bare<T: Encode>(call: Call<T>) -> OpaqueExtrinsic {
    let mut bytes = Preamble::<(), (), ()>::Bare(4).encode();
    bytes.extend(call.encode());
    OpaqueExtrinsic::from_bytes(&Vec::<u8>::encode(&bytes)).unwrap()
}

fn decoded(
    rows: Vec<shukuzo_store::file::Row>,
    table: &Arc<Table>,
) -> Result<Vec<RecordBatch>, StoreError> {
    shukuzo_store::schema::decode_extrinsics_selected(
        shukuzo_store::import::batch(
            &Entry::Extrinsics,
            &super::versions(&Entry::Extrinsics, &rows)?,
            shukuzo_store::import::Keys::Suffix,
            shukuzo_store::import::Empty::Include,
        )?,
        table,
        None,
        None,
        crate::admission(),
    )?
    .collect()
}

fn encoded(table: &Table, value: &dyn Array, row: usize) -> Vec<u8> {
    let value = value.as_struct();
    assert!(value.is_valid(row));
    let preamble = value.column(0).as_primitive::<arrow::datatypes::UInt8Type>();
    assert!(preamble.is_valid(row));
    let extension = if value.column(4).data_type() == &DataType::Null {
        None
    } else {
        Some(value.column(4).as_struct())
    };
    let version = extension.filter(|value| value.is_valid(row)).map(|value| {
        let tag = value.column(0).as_primitive::<arrow::datatypes::UInt8Type>();
        assert!(tag.is_valid(row));
        tag.value(row)
    });
    let mut header = vec![preamble.value(row)];
    if let Some(version) = version {
        header.push(version);
    }
    let preamble = Preamble::<(), (), ()>::decode(&mut header.as_slice()).unwrap();
    let signed = match preamble {
        Preamble::Bare(_) => {
            assert!(version.is_none());
            false
        }
        Preamble::Signed(..) => {
            assert_eq!(version, Some(0));
            true
        }
        Preamble::General(expected, ()) => {
            assert_eq!(version, Some(expected));
            false
        }
    };
    let root = |index, column: &dyn Array| {
        shukuzo_core::encode::rows(table.types(), index, column).unwrap().row(row).unwrap()
    };
    let mut payload = preamble.encode();
    if signed {
        for index in 0..2 {
            assert!(value.column(index + 1).is_valid(row));
            payload.extend(root(index, value.column(index + 1).as_ref()));
        }
    } else {
        for index in [1, 2, 5] {
            assert!(value.column(index).is_null(row));
        }
    }
    if let Some(version) = version {
        let extension = extension.unwrap();
        let variants = extension.column(1).as_struct();
        assert!(variants.is_valid(row));
        let member = variants.column_by_name(&version.to_string()).unwrap();
        assert!(member.is_valid(row));
        let prefix = format!("{version}::");
        for (index, (_, field)) in table.types().columns().iter().enumerate().skip(3) {
            if let Some(name) = field.name().strip_prefix(&prefix) {
                payload
                    .extend(root(index, member.as_struct().column_by_name(name).unwrap().as_ref()));
            }
        }
    }
    payload.extend(root(2, value.column(3).as_ref()));
    payload.encode()
}

fn body_changes(store: &Store, bytes: &[u8], blocks: core::ops::RangeInclusive<u32>) -> Vec<u8> {
    let shukuzo_store::file::ReadFile { kind, range: _, mut rows, charge: _charge } =
        crate::code::read_file(store, bytes);
    rows.retain(|row| blocks.contains(&row.block));
    crate::code::write_file(store, &kind, &shukuzo_store::file::Range::Changes(blocks), &rows)
}

#[test]
fn typed_body_reads_follow_execution_metadata() {
    let old = runtime(1, 1, meta_type::<Call<u32>>());
    let pending = runtime(2, 2, meta_type::<Call<u64>>());
    let substitute = runtime(2, 2, meta_type::<Call<u16>>());
    let later = runtime(3, 3, meta_type::<Call<u8>>());
    let states = vec![
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), pending.clone())]),
        BTreeMap::from([(CODE.to_vec(), pending.clone())]),
        BTreeMap::from([(CODE.to_vec(), later)]),
    ];
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(7_u32)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(11_u16)))]),
        (StateVersion::V1, Vec::new()),
    ];
    // reason: bootstrapped at 4093, the store closes the file range's last two blocks.
    let (_source_directory, source, headers, mut authority, document) = history_with_bodies(
        &states,
        4093,
        json!({"4094": format!("0x{}", hex::encode(&substitute))}),
        &bodies,
    );
    let snapshots = [CODE].map(|key| {
        file(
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
        advance_body(
            &source,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            bodies[index].0,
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
    let code = [CODE].map(|key| {
        file(
            &source,
            &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Main(
                Entry::of(key).into_owned(),
            ))),
            4094,
        )
        .unwrap()
    });
    let combined = file(
        &source,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)),
        4094,
    )
    .unwrap();
    check(&source, combined.clone(), None, &headers[1..3], &bodies[1..3]);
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
    for bytes in snapshots.iter().chain(&code) {
        let _ = written::storage(&source, &target, bytes, &proven).unwrap();
    }
    let old_table = mapping(&old).0;
    let (new_table, identity) = mapping(&substitute);
    let (pending_table, pending_identity) = mapping(&pending);
    assert_ne!(identity, pending_identity);
    // A call is read as one opaque value without a walk; encoding walks it and refuses the
    // substitute's call bytes under the pending metadata.
    let pending_rows = decoded(new_rows.clone(), &pending_table).unwrap();
    let calls = pending_rows[0].column(3).as_struct().column_by_name("call").unwrap();
    assert_matches!(
        shukuzo_core::encode::rows(pending_table.types(), 2, calls.as_ref())
            .and_then(|encode| encode.row(0)),
        Err(shukuzo_core::encode::EncodeError::InvalidOpaque { ty: _, source: _ })
    );
    let _ = decoded(new_rows, &new_table).unwrap();
    for (bytes, range) in
        [(&old_file, 4094..=4094), (&new_file, 4095..=4095), (&combined, 4094..=4095)]
    {
        let imported = written::storage(&source, &target, bytes, &proven).unwrap();
        assert_eq!(imported.range(), range.clone());
        let decoded = crate::code::typed_batches(&source, &imported).unwrap();
        for batch in decoded {
            let block = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>().value(0);
            let table = if block == 4094 { &old_table } else { &new_table };
            assert_eq!(batch.schema().field(3).data_type(), table.field().data_type());
            // The typed row is the body's extrinsic: it decodes from those bytes alone.
            let original = bodies[(block - 4093) as usize].1[0].encode();
            assert_eq!(
                batch.column(3).slice(0, 1).to_data(),
                table
                    .rows(&[Some(&original)], &mut shukuzo_core::memory::Charge::default())
                    .unwrap()
                    .to_data()
            );
            assert_eq!(encoded(table, batch.column(3).as_ref(), 0), original);
        }
    }
}

fn check(
    store: &Store,
    bytes: Vec<u8>,
    mapping: Option<&(Arc<Table>, String)>,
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
    let mut reader = Vec::new();
    for rows in rows.chunks(513) {
        if let Some((table, _)) = mapping {
            reader.extend(decoded(rows.to_vec(), table).unwrap());
        } else {
            reader.push(
                shukuzo_store::import::batch(
                    &Entry::Extrinsics,
                    &super::versions(&Entry::Extrinsics, rows).unwrap(),
                    shukuzo_store::import::Keys::Suffix,
                    shukuzo_store::import::Empty::Include,
                )
                .unwrap(),
            );
        }
    }
    let mut actual = BTreeMap::<u32, BTreeMap<u32, Vec<u8>>>::new();
    for batch in reader {
        match mapping {
            Some((table, _)) => {
                assert_eq!(batch.schema().field(3).data_type(), table.field().data_type())
            }
            None => assert_eq!(batch.schema().field(3).data_type(), &DataType::Binary),
        }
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
            let encoded = if let Some((table, _)) = mapping {
                // The typed row is the body's extrinsic: it decodes from those bytes alone.
                let original = bodies[position].1[indices.value(row) as usize].encode();
                assert_eq!(
                    batch.column(3).slice(row, 1).to_data(),
                    table
                        .rows(&[Some(&original)], &mut shukuzo_core::memory::Charge::default())
                        .unwrap()
                        .to_data()
                );
                let reconstructed = encoded(table, batch.column(3).as_ref(), row);
                assert_eq!(reconstructed, original);
                reconstructed
            } else {
                batch.column(3).as_binary::<i32>().value(row).to_vec()
            };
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
    let old = runtime(1, 1, meta_type::<Call<u32>>());
    let new = runtime(2, 2, meta_type::<Call<u32>>());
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
            BTreeMap::from([(CODE.to_vec(), if index < 3 { old.clone() } else { new.clone() })])
        })
        .collect::<Vec<_>>();
    // Bootstrapped at 4091 and 4092, stores close bodies from 4092 and 4093 through 4095.
    let (_directory, source, headers, _authority, document) =
        history_with_bodies(&states, 4091, json!({}), &bodies);
    let old_mapping = mapping(&old);
    assert_eq!(old_mapping.1, mapping(&new).1);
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
        check(&source, bytes, Some(&old_mapping), &headers[blocks.clone()], &bodies[blocks]);
    }
}

#[test]
fn typed_body_read_rejects_invalid_extrinsic() {
    let code = runtime(1, 1, meta_type::<Call<u32>>());
    let states = vec![BTreeMap::from([(CODE.to_vec(), code.clone())]); 4];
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
        history_with_bodies(&states, first, json!({}), &bodies);
    for index in 1..states.len() {
        advance_body(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            bodies[index].0,
            &bodies[index].1,
        );
    }
    crate::code::settle(&store).unwrap();
    let bytes = file(
        &store,
        &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)),
        headers[1].number,
    )
    .unwrap();
    check(&store, bytes.clone(), None, &headers[1..], &bodies[1..]);
    let shukuzo_store::file::ReadFile { kind: _, range: _, rows, charge: _charge } =
        crate::code::read_file(&store, &bytes);
    assert!(matches!(
        decoded(rows, &mapping(&code).0),
        Err(ref error) if error.kind() == ErrorKind::Source
    ));
}

#[test]
fn extrinsic_files_cross_execution_schema_ranges() {
    let old = runtime(1, 1, meta_type::<Call<u32>>());
    let pending = runtime(2, 2, meta_type::<Call<u64>>());
    let substitute = runtime(2, 2, meta_type::<Call<u16>>());
    let new = runtime(3, 2, meta_type::<Call<Compact<u32>>>());
    let states = vec![
        BTreeMap::from([(CODE.to_vec(), old.clone())]),
        BTreeMap::from([(CODE.to_vec(), pending)]),
        BTreeMap::from([(CODE.to_vec(), new.clone())]),
        BTreeMap::from([(CODE.to_vec(), new.clone())]),
        BTreeMap::from([(CODE.to_vec(), new.clone())]),
    ];
    let bodies = vec![
        (StateVersion::V0, Vec::new()),
        (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(41_u32)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(43_u16)))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(Compact(47_u32))))]),
        (StateVersion::V1, vec![bare(Call::Example(ExampleCall::Value(Compact(53_u32))))]),
    ];
    let (_directory, store, headers, mut authority, _document) = history_with_bodies(
        &states,
        4091,
        json!({"4092": format!("0x{}", hex::encode(&substitute))}),
        &bodies,
    );
    for index in 1..states.len() {
        advance_body(
            &store,
            &mut authority,
            &headers[index],
            &states[index - 1],
            &states[index],
            bodies[index].0,
            &bodies[index].1,
        );
    }
    let kind = Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics));
    {
        let _closing = store.import_lock().upgradable_read();
        store.close().map(|closed| assert_eq!(closed, Some(4093..=4095)))
    }
    .unwrap();
    let bytes = file(&store, &kind, 4092).unwrap();
    check(&store, bytes.clone(), None, &headers[1..], &bodies[1..]);
    let shukuzo_store::file::ReadFile { kind: _, range, rows, charge: _charge } =
        crate::code::read_file(&store, &bytes);
    assert_eq!(range, shukuzo_store::file::Range::Changes(4092..=4095));
    for (code, start, end) in [(&old, 1, 1), (&substitute, 2, 2), (&new, 3, 4)] {
        let blocks = headers[start].number..=headers[end].number;
        let selected =
            rows.iter().filter(|row| blocks.contains(&row.block)).cloned().collect::<Vec<_>>();
        assert_ne!(selected, []);
        let bytes = crate::code::write_file(
            &store,
            &kind,
            &shukuzo_store::file::Range::Changes(blocks),
            &selected,
        );
        check(&store, bytes, Some(&mapping(code)), &headers[start..=end], &bodies[start..=end]);
    }
    let changes = store.changes(&kind, 4092).unwrap();
    let mut actual = BTreeMap::new();
    for batch in crate::code::typed_batches(&store, &changes).unwrap() {
        let blocks = batch.column(1).as_primitive::<arrow::datatypes::UInt32Type>();
        for row in 0..batch.num_rows() {
            let number = blocks.value(row);
            let code = match number {
                4092 => &old,
                4093 => &substitute,
                4094 | 4095 => &new,
                _ => panic!("unexpected body block {number}"),
            };
            let table = mapping(code).0;
            assert_eq!(batch.schema().field(3).data_type(), table.field().data_type());
            // The typed row is the body's extrinsic: it decodes from those bytes alone.
            let position = headers.iter().position(|header| header.number == number).unwrap();
            let original = bodies[position].1[0].encode();
            assert_eq!(
                batch.column(3).slice(row, 1).to_data(),
                table
                    .rows(&[Some(&original)], &mut shukuzo_core::memory::Charge::default())
                    .unwrap()
                    .to_data()
            );
            let reconstructed = encoded(&table, batch.column(3).as_ref(), row);
            assert_eq!(reconstructed, original);
            assert!(actual.insert(number, reconstructed).is_none());
        }
    }
    assert_eq!(
        actual,
        headers[1..]
            .iter()
            .zip(&bodies[1..])
            .map(|(header, (_, body))| (header.number, body[0].encode()))
            .collect()
    );
}

#[test]
fn extrinsic_read_shape_follows_metadata_version() {
    let unit = meta_type::<()>();
    let metadata = v15::RuntimeMetadataV15::new(
        Vec::new(),
        v15::ExtrinsicMetadata {
            version: 4,
            address_ty: meta_type::<MultiAddress<AccountId32, u32>>(),
            signature_ty: meta_type::<[u8; 64]>(),
            call_ty: meta_type::<Call<u32>>(),
            extra_ty: meta_type::<u16>(),
            signed_extensions: vec![v15::SignedExtensionMetadata {
                identifier: "Sequence",
                ty: meta_type::<u16>(),
                additional_signed: unit,
            }],
        },
        unit,
        Vec::new(),
        v15::OuterEnums {
            call_enum_ty: meta_type::<Call<u32>>(),
            event_enum_ty: unit,
            error_enum_ty: unit,
        },
        v15::CustomMetadata { map: BTreeMap::new() },
    );
    let legacy = metadata_code(1, 1, metadata.into());
    let old = crate::code::metadata_runtime(
        1,
        meta_type::<u32>(),
        frame_metadata::v14::StorageHasher::Identity,
    );
    for (code, typed) in [(old, false), (legacy, true)] {
        let states = vec![BTreeMap::from([(CODE.to_vec(), code.clone())]); 3];
        let bodies = vec![
            (StateVersion::V0, Vec::new()),
            (StateVersion::V0, Vec::new()),
            (StateVersion::V0, vec![bare(Call::Example(ExampleCall::Value(59_u32)))]),
        ];
        // reason: bootstrapped at 4093, the store closes the file range's last two blocks.
        let (_directory, store, headers, mut authority, _document) =
            history_with_bodies(&states, 4093, json!({}), &bodies);
        for index in 1..states.len() {
            advance_body(
                &store,
                &mut authority,
                &headers[index],
                &states[index - 1],
                &states[index],
                bodies[index].0,
                &bodies[index].1,
            );
        }
        let mapping = if typed { Some(mapping(&code)) } else { None };
        check(
            &store,
            file(
                &store,
                &Kind::Storage(shukuzo_store::file::Storage::Changes(Entry::Extrinsics)),
                4094,
            )
            .unwrap(),
            mapping.as_ref(),
            &headers[1..],
            &bodies[1..],
        );
    }
}
