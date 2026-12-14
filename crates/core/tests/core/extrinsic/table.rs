use std::collections::BTreeMap;
use std::io::Read as _;
use std::sync::Arc;

use arrow::array::{Array as _, ArrayRef, AsArray as _};
use frame_decode::extrinsics::{ExtrinsicInfoError, ExtrinsicTypeInfo as _};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::build::Fields;
use scale_info::{MetaType, Path, Type, TypeDef, TypeInfo, TypeParameter};
use shukuzo_core::error::ErrorKind;
use shukuzo_core::extrinsic::ExtrinsicError;
use shukuzo_core::extrinsic::table::Table;
use shukuzo_core::memory::Charge;
use sp_runtime::generic::{Preamble, UncheckedExtrinsic};

use crate::extrinsic::{Call, Ledger, metadata, table};

/// A runtime of the protected V14 vector: spec version, metadata, the identity a store gives
/// it and its bodies by block.
pub(crate) type Runtime = (u64, Arc<RuntimeMetadataPrefixed>, [u8; 32], Vec<(u64, Vec<Vec<u8>>)>);

pub(crate) fn runtimes() -> Vec<Runtime> {
    let vector: serde_json::Value =
        serde_json::from_slice(&shukuzo_test_utils::vectors::protected("v14-bodies/bodies.json"))
            .unwrap();
    let runtimes = vector["runtimes"].as_array().unwrap();
    assert_eq!(runtimes.len(), 43);
    runtimes
        .iter()
        .map(|runtime| {
            let spec = runtime["spec_version"].as_u64().unwrap();
            let mut bytes = Vec::new();
            let _ = flate2::read::GzDecoder::new(
                &shukuzo_test_utils::vectors::protected(format!(
                    "v14-bodies/metadata/{spec}.scale.gz"
                ))[..],
            )
            .read_to_end(&mut bytes)
            .unwrap();
            assert_eq!(
                hex::encode(sp_crypto_hashing::sha2_256(&bytes)),
                runtime["metadata_sha256"].as_str().unwrap()
            );
            let metadata = RuntimeMetadataPrefixed::decode_all(&mut &bytes[..]).unwrap();
            let blocks = runtime["blocks"]
                .as_array()
                .unwrap()
                .iter()
                .map(|block| {
                    let extrinsics = block["extrinsics"].as_array().unwrap().iter();
                    (
                        block["number"].as_u64().unwrap(),
                        extrinsics
                            .map(|item| hex::decode(&item.as_str().unwrap()[2..]).unwrap())
                            .collect(),
                    )
                })
                .collect();
            (spec, Arc::new(metadata), sp_crypto_hashing::blake2_256(&bytes), blocks)
        })
        .collect()
}

fn declared(metadata: &RuntimeMetadataPrefixed) -> &v14::RuntimeMetadataV14 {
    let RuntimeMetadata::V14(metadata) = &metadata.1 else { panic!("V14 metadata") };
    metadata
}

fn field<'a>(value: &'a ArrayRef, name: &str) -> &'a ArrayRef {
    value.as_struct().column_by_name(name).unwrap()
}

#[test]
fn v14_rows_match_frame_decode() {
    for (spec, metadata, identity, blocks) in runtimes() {
        let declared = declared(&metadata);
        let table = Table::try_new(Arc::clone(&metadata), &identity).unwrap().unwrap();
        let types = table.types();
        let roots: Vec<u32> = types.columns().iter().map(|(id, _)| *id).collect();
        let signature = declared.extrinsic_signature_info().unwrap();
        let extensions = declared.extrinsic_extension_info(None).unwrap();
        assert_eq!(roots[..2], [signature.address_id, signature.signature_id]);
        assert_eq!(
            roots[3..],
            extensions.extension_ids.iter().map(|extension| extension.id).collect::<Vec<_>>()
        );
        let mut signed = 0;
        for (number, extrinsics) in blocks {
            for (index, bytes) in extrinsics.iter().enumerate() {
                let at = format!("spec {spec} block {number} extrinsic {index}");
                let decoded = frame_decode::extrinsics::decode_extrinsic(
                    &mut &bytes[..],
                    declared,
                    &declared.types,
                )
                .unwrap();
                let row = table.rows(&[Some(bytes)], &mut Charge::default()).unwrap();
                assert_eq!(
                    crate::support::extrinsic::encode(&table, row.as_ref()).unwrap()(0).unwrap(),
                    *bytes,
                    "{at}"
                );
                let call = &bytes[decoded.call_data_range()];
                assert_eq!(call[..2], [decoded.pallet_index(), decoded.call_index()], "{at}");
                let mut parts = vec![(2, "call", decoded.call_data_range())];
                let expected = decoded.signature_payload().map(|payload| {
                    signed += 1;
                    let address = &bytes[payload.address_range()];
                    assert_eq!(address[0], 0, "{at}: MultiAddress::Id");
                    parts.push((0, "address", payload.address_range()));
                    parts.push((1, "signature", payload.signature_range()));
                    &address[1..]
                });
                assert_eq!(
                    table.signed_account(bytes, &mut Charge::default()).unwrap(),
                    expected,
                    "{at}"
                );
                let account = field(&row, "signed_account").as_fixed_size_binary();
                assert_eq!(account.iter().next().unwrap(), expected, "{at}");
                let extensions = decoded.transaction_extension_payload();
                let extensions = extensions.into_iter().flat_map(|extensions| extensions.iter());
                for (index, extension) in extensions.enumerate() {
                    parts.push((3 + index, extension.name(), extension.range()));
                }
                for (root, name, range) in parts {
                    let mut input = &bytes[range];
                    let expected = crate::support::decode::column(types, root, &mut input).unwrap();
                    assert!(input.is_empty(), "{at}: {name}");
                    let actual = match root {
                        0..3 => field(&row, name),
                        _ => field(field(field(field(&row, "extensions"), "variants"), "0"), name),
                    };
                    assert_eq!(**actual, **expected.value(), "{at}: {name}");
                }
            }
        }
        assert!(signed > 0, "spec {spec} signed bodies");
    }
}

#[test]
fn v14_tables_equal_their_v15_declaration() {
    for (spec, metadata, identity, blocks) in runtimes() {
        let declared = declared(&metadata).clone();
        let parameter = |name: &str| {
            let ty = declared.types.resolve(declared.extrinsic.ty.id).unwrap();
            let parameter = ty.type_params.iter().find(|candidate| candidate.name == name).unwrap();
            parameter.ty.unwrap()
        };
        let call = parameter("Call");
        // reason: V15 names as its event enum the record type's event field, which V14 leaves
        // undeclared.
        let event = declared
            .pallets
            .iter()
            .find(|pallet| pallet.name == "System")
            .and_then(|pallet| pallet.storage.as_ref())
            .and_then(|storage| storage.entries.iter().find(|entry| entry.name == "Events"))
            .map(|entry| match &entry.ty {
                v14::StorageEntryType::Plain(ty) => ty.id,
                v14::StorageEntryType::Map { .. } => panic!("plain events entry"),
            })
            .map(|events| {
                let TypeDef::Sequence(records) = &declared.types.resolve(events).unwrap().type_def
                else {
                    panic!("event records")
                };
                let TypeDef::Composite(record) =
                    &declared.types.resolve(records.type_param.id).unwrap().type_def
                else {
                    panic!("event record")
                };
                record.fields[1].ty
            })
            .unwrap();
        let v15 = RuntimeMetadataPrefixed(
            metadata.0,
            RuntimeMetadata::V15(v15::RuntimeMetadataV15 {
                pallets: Vec::new(),
                extrinsic: v15::ExtrinsicMetadata {
                    version: declared.extrinsic.version,
                    address_ty: parameter("Address"),
                    call_ty: call,
                    signature_ty: parameter("Signature"),
                    extra_ty: parameter("Extra"),
                    signed_extensions: declared
                        .extrinsic
                        .signed_extensions
                        .iter()
                        .map(|extension| v15::SignedExtensionMetadata {
                            identifier: extension.identifier.clone(),
                            ty: extension.ty,
                            additional_signed: extension.additional_signed,
                        })
                        .collect(),
                },
                ty: declared.ty,
                apis: Vec::new(),
                outer_enums: v15::OuterEnums {
                    call_enum_ty: call,
                    event_enum_ty: event,
                    error_enum_ty: call,
                },
                custom: v15::CustomMetadata { map: BTreeMap::new() },
                types: declared.types,
            }),
        );
        let first = Table::try_new(Arc::clone(&metadata), &identity).unwrap().unwrap();
        let second = Table::try_new(Arc::new(v15), &identity).unwrap().unwrap();
        assert_eq!(first.field(), second.field(), "spec {spec}");
        assert_eq!(first.types().columns(), second.types().columns());
        assert!(first.compatible(&second), "spec {spec}");
        for (_, extrinsics) in blocks {
            let encoded: Vec<_> = extrinsics.iter().map(|extrinsic| Some(&extrinsic[..])).collect();
            let rows = first.rows(&encoded, &mut Charge::default()).unwrap();
            assert_eq!(*rows, *second.rows(&encoded, &mut Charge::default()).unwrap());
        }
    }
}

/// An `UncheckedExtrinsic` declaring its Address and Signature parameters but no Call.
struct Extrinsic;

impl TypeInfo for Extrinsic {
    type Identity = Self;

    fn type_info() -> Type {
        Type::builder()
            .path(Path::new("UncheckedExtrinsic", module_path!()))
            .type_params(vec![
                TypeParameter::new("Address", Some(scale_info::meta_type::<[u8; 32]>())),
                TypeParameter::new("Signature", Some(scale_info::meta_type::<[u8; 64]>())),
            ])
            .composite(Fields::unnamed().field(|field| field.ty::<Vec<u8>>()))
    }
}

fn declaring(ty: MetaType) -> Arc<RuntimeMetadataPrefixed> {
    let unit = scale_info::meta_type::<()>();
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(v14::RuntimeMetadataV14::new(
            Vec::new(),
            v14::ExtrinsicMetadata { version: 4, ty, signed_extensions: Vec::new() },
            unit,
        )),
    ))
}

#[test]
fn v14_declaration_requires_its_extrinsic_parameters() {
    assert!(matches!(
        Table::try_new(declaring(scale_info::meta_type::<()>()), &crate::support::schema::IDENTITY),
        Err(ExtrinsicError::MissingCall)
    ));
    let metadata = declaring(scale_info::meta_type::<Extrinsic>());
    assert!(matches!(
        Table::try_new(metadata, &crate::support::schema::IDENTITY),
        Err(ExtrinsicError::MissingCall)
    ));
}

fn same_buffers(left: &arrow::array::ArrayData, right: &arrow::array::ArrayData) {
    assert_eq!(left.data_type(), right.data_type());
    assert_eq!((left.len(), left.offset()), (right.len(), right.offset()));
    assert_eq!(left.buffers(), right.buffers());
    assert_eq!(
        left.nulls().map(|nulls| (nulls.offset(), nulls.inner().values())),
        right.nulls().map(|nulls| (nulls.offset(), nulls.inner().values())),
    );
    assert_eq!(left.child_data().len(), right.child_data().len());
    // reason: the two child counts are equal above.
    for (left, right) in left.child_data().iter().zip(right.child_data()) {
        same_buffers(left, right);
    }
}

#[test]
fn selected_extrinsic_fields_match_complete_output() {
    let table = table(metadata(scale_info::meta_type::<u64>()));
    let mut signed = Preamble::<_, _, _>::Signed(7_u64, [9_u8; 64], 3_u16).encode();
    signed.extend(Call::Ledger(Ledger::Value(5)).encode());
    let signed = signed.encode();
    let mut bare = Preamble::<(), (), ()>::Bare(4).encode();
    bare.extend(Call::Ledger(Ledger::Empty).encode());
    let bare = bare.encode();
    let mut general = Preamble::<(), (), ()>::General(7, ()).encode();
    general.extend(11_u32.encode());
    general.extend(13_u16.encode());
    general.extend(Call::Ledger(Ledger::Value(17)).encode());
    let general = general.encode();
    let encoded = [Some(signed.as_slice()), Some(bare.as_slice()), Some(general.as_slice()), None];
    let complete = table.rows(&encoded, &mut Charge::default()).unwrap();
    for path in [vec![0], vec![1], vec![3, 0], vec![4, 0], vec![4, 1, 0, 0], vec![4, 1, 2, 1]] {
        let selected = table
            .selection(core::slice::from_ref(&path))
            .and_then(|selection| {
                table.rows_selection(&encoded, &selection, &mut Charge::default())
            })
            .unwrap();
        let mut old = &complete;
        let mut new = &selected;
        for position in &path {
            old = old.as_struct().column(*position);
            new = new.as_struct().column(0);
        }
        same_buffers(&new.to_data(), &old.to_data());
        assert_eq!(selected.nulls(), complete.nulls());
    }
    let selected = table
        .selection(&[vec![1], vec![3, 0]])
        .and_then(|selection| table.rows_selection(&encoded, &selection, &mut Charge::default()))
        .unwrap();
    assert_eq!(selected.as_struct().num_columns(), 2);
    assert_eq!(selected.as_struct().column(0).to_data(), complete.as_struct().column(1).to_data());
    assert_eq!(
        table
            .selection(&[vec![]])
            .and_then(|selection| table.rows_selection(
                &encoded,
                &selection,
                &mut Charge::default()
            ))
            .unwrap()
            .to_data(),
        complete.to_data()
    );
    assert_eq!(
        table
            .selection(&[])
            .and_then(|selection| table.rows_selection(
                &encoded,
                &selection,
                &mut Charge::default()
            ))
            .unwrap()
            .logical_null_count(),
        4
    );
    let mut bad = signed.clone();
    bad.push(9);
    let _ = table
        .selection(&[vec![1]])
        .and_then(|selection| {
            table.rows_selection(&[Some(&bad)], &selection, &mut Charge::default())
        })
        .unwrap_err();
}

#[test]
fn a_body_ends_at_its_last_active_selected_root() {
    let table = table(metadata(scale_info::meta_type::<u64>()));
    let read = |rows: &[Option<&[u8]>], paths: &[Vec<usize>]| {
        table.rows_selection(rows, &table.selection(paths).unwrap(), &mut Charge::default())
    };
    let signed = Preamble::Signed(7_u64, (), ()).encode().encode();
    let bare = Preamble::<(), (), ()>::Bare(4).encode().encode();
    let general = Preamble::<(), (), _>::General(7, 11_u32).encode().encode();
    let empty = Preamble::<(), (), ()>::General(3, ()).encode().encode();
    let rows = [Some(signed.as_slice()), Some(&bare), Some(&general), Some(&empty), None];
    let selected = read(&rows, &[vec![1], vec![4, 1, 2, 0]]).unwrap();
    let address = field(&selected, "address").as_primitive::<arrow::datatypes::UInt64Type>();
    assert_eq!(address.iter().collect::<Vec<_>>(), [Some(7), None, None, None, None]);
    let extensions = field(&selected, "extensions");
    let mode = field(field(field(extensions, "variants"), "7"), "Mode");
    assert_eq!(
        mode.as_primitive::<arrow::datatypes::UInt32Type>().iter().collect::<Vec<_>>(),
        [None, None, Some(11), None, None]
    );
    assert!(selected.is_null(4));
    let short = Preamble::Signed(7_u32, (), ()).encode().encode();
    for (bytes, path) in [
        (&short, vec![1]),
        (&signed, vec![2]),
        (&signed, vec![3]),
        (&general, vec![4, 1, 2, 1]),
        (&general, vec![3]),
    ] {
        assert!(matches!(read(&[Some(bytes)], &[path]), Err(ExtrinsicError::InvalidComponent(_))));
        assert!(matches!(
            table.rows(&[Some(bytes)], &mut Charge::default()),
            Err(ExtrinsicError::InvalidComponent(_))
        ));
    }
    let unknown = Preamble::<(), (), ()>::General(9, ()).encode().encode();
    assert!(matches!(
        read(&[Some(&unknown)], &[vec![1]]),
        Err(ExtrinsicError::UnknownVersion { version: 9 })
    ));
}

#[test]
fn v14_extrinsics_with_a_call_require_address_and_signature_types() {
    let metadata =
        declaring(scale_info::meta_type::<UncheckedExtrinsic<[u8; 32], Call, [u8; 64], ()>>());
    let complete =
        Table::try_new(Arc::clone(&metadata), &crate::support::schema::IDENTITY).unwrap().unwrap();
    let mut payload = Preamble::<_, _, _>::Signed([7_u8; 32], [9_u8; 64], ()).encode();
    payload.extend(Call::Ledger(Ledger::Empty).encode());
    let encoded = payload.encode();
    let rows = complete.rows(&[Some(&encoded)], &mut Charge::default()).unwrap();
    assert_eq!(
        crate::support::extrinsic::encode(&complete, rows.as_ref()).unwrap()(0).unwrap(),
        encoded
    );
    let RuntimeMetadata::V14(declared) = &metadata.1 else {
        panic!("V14 metadata");
    };
    for (missing, expected) in [
        ("Address", ExtrinsicInfoError::ExtrinsicAddressTypeNotFound),
        ("Signature", ExtrinsicInfoError::ExtrinsicSignatureTypeNotFound),
    ] {
        let mut damaged = declared.clone();
        damaged.types.types[damaged.extrinsic.ty.id as usize]
            .ty
            .type_params
            .retain(|parameter| parameter.name != missing);
        let metadata = Arc::new(RuntimeMetadataPrefixed(
            frame_metadata::META_RESERVED,
            RuntimeMetadata::V14(damaged),
        ));
        let error = Table::try_new(metadata, &crate::support::schema::IDENTITY).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source);
        assert!(matches!(error, ExtrinsicError::ReadSignature(actual) if *actual == expected));
    }
}
