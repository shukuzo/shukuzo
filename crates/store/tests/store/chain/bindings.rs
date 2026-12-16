use std::collections::BTreeMap;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use scale_info::{TypeDef, TypeDefPrimitive};
use shukuzo_core::memory::Charge;
use shukuzo_core::merkle::Entry;
use shukuzo_store::code::declared::{Held, Kind, Unread};
use shukuzo_store::runtime::{Code, Metadata};
use shukuzo_store::{Store, StoreError};

static METADATA: std::sync::LazyLock<v14::RuntimeMetadataV14> = std::sync::LazyLock::new(|| {
    let bytes = shukuzo_test_utils::vectors::protected(
        "runtime/47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f.metadata",
    );
    let RuntimeMetadata::V14(metadata) =
        RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap().1
    else {
        unreachable!()
    };
    metadata
});

fn recorded_metadata() -> v14::RuntimeMetadataV14 {
    METADATA.clone()
}

fn event_types(metadata: &v14::RuntimeMetadataV14) -> (usize, usize, u32, u32, u32, u32, u32) {
    let system = metadata.pallets.iter().position(|pallet| pallet.name == "System").unwrap();
    let events = metadata.pallets[system]
        .storage
        .as_ref()
        .unwrap()
        .entries
        .iter()
        .position(|entry| entry.name == "Events")
        .unwrap();
    let v14::StorageEntryType::Plain(sequence) =
        metadata.pallets[system].storage.as_ref().unwrap().entries[events].ty
    else {
        unreachable!()
    };
    let TypeDef::Sequence(sequence_ty) = &metadata.types.resolve(sequence.id).unwrap().type_def
    else {
        unreachable!()
    };
    let record = sequence_ty.type_param.id;
    let TypeDef::Composite(record_ty) = &metadata.types.resolve(record).unwrap().type_def else {
        unreachable!()
    };
    (
        system,
        events,
        sequence.id,
        record,
        record_ty.fields[0].ty.id,
        record_ty.fields[1].ty.id,
        record_ty.fields[2].ty.id,
    )
}

fn prepare(metadata: RuntimeMetadata) -> Result<Metadata, StoreError> {
    Metadata::try_new(&RuntimeMetadataPrefixed(frame_metadata::META_RESERVED, metadata).encode())
}

fn missing_event_type(missing: &Metadata) {
    assert_eq!(
        missing.resolution().as_ref().unwrap().events,
        Err(Unread::UnknownType { entry: String::from("System.Events"), id: u32::MAX })
    );
}

fn metadata_v15(metadata: v14::RuntimeMetadataV14) -> RuntimeMetadata {
    let event = event_types(&metadata).5;
    RuntimeMetadata::V15(v15::RuntimeMetadataV15 {
        types: metadata.types,
        pallets: metadata
            .pallets
            .into_iter()
            .map(|pallet| v15::PalletMetadata {
                name: pallet.name,
                storage: pallet.storage,
                calls: pallet.calls,
                event: pallet.event,
                constants: pallet.constants,
                error: pallet.error,
                index: pallet.index,
                docs: vec![],
            })
            .collect(),
        extrinsic: v15::ExtrinsicMetadata {
            version: metadata.extrinsic.version,
            address_ty: metadata.ty,
            call_ty: metadata.ty,
            signature_ty: metadata.ty,
            extra_ty: metadata.ty,
            signed_extensions: metadata
                .extrinsic
                .signed_extensions
                .into_iter()
                .map(|extension| v15::SignedExtensionMetadata {
                    identifier: extension.identifier,
                    ty: extension.ty,
                    additional_signed: extension.additional_signed,
                })
                .collect(),
        },
        ty: metadata.ty,
        apis: vec![],
        outer_enums: v15::OuterEnums {
            call_enum_ty: metadata.ty,
            event_enum_ty: event.into(),
            error_enum_ty: metadata.ty,
        },
        custom: v15::CustomMetadata { map: BTreeMap::new() },
    })
}

#[test]
fn event_entry_selected_by_shape() {
    let expected = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
            .into_owned(),
    );
    let executor = shukuzo_test_support::runtime::executor();
    // These include Finney and Asset Hub runtime metadata without creating a parachain Store.
    for name in [
        "47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f",
        "739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77",
        "62631e64fcf53d18e4064adea71a556aeff18519d8c8a5d71711e1e1b3ab2fcc",
        "1465b45cc42bd7347a5d792092abfff3fbea88d0624679534a0dc3abe8c37175",
    ] {
        let bytes = shukuzo_test_utils::vectors::protected(format!("runtime/{name}.blob"));
        let metadata = Code::try_new(&bytes, &executor).unwrap().metadata().unwrap();
        assert_eq!(
            metadata.resolution().as_ref().unwrap().event().as_ref(),
            Some(&expected),
            "runtime {name}"
        );
    }
    let (_, metadata) = crate::support::finney_metadata();
    assert_eq!(metadata.original().1.version(), 16);
    assert_eq!(metadata.resolution().as_ref().unwrap().event().as_ref(), Some(&expected));
    let metadata = prepare(metadata_v15(recorded_metadata())).unwrap();
    assert_eq!(metadata.resolution().as_ref().unwrap().event().as_ref(), Some(&expected));
    for name in [
        "37a9655b95082a5bf9e7edcbdb0c4d2972bae0b5cc58bdebdc7c41b64fca20fe",
        "e93ca5a470e38164262c423d5d5338c09bc63d8d0f495e874f4ba0eeeca5fb3b",
    ] {
        let bytes = shukuzo_test_utils::vectors::protected(format!("runtime/{name}.metadata"));
        let metadata =
            prepare(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap().1).unwrap();
        assert_eq!(
            metadata.resolution().as_ref().unwrap_err().to_string(),
            format!("metadata version {}", metadata.original().1.version())
        );
    }
}

#[test]
fn a_plain_list_of_records_selects_by_its_outer_event_alone() {
    let original = recorded_metadata();
    let (system, events, sequence, record, phase, event, topics) = event_types(&original);
    for case in 0..=16 {
        let mut metadata = original.clone();
        match case {
            0 => {
                let _ = metadata.pallets[system].storage.as_mut().unwrap().entries.remove(events);
            }
            1 => {
                metadata.pallets[system].storage.as_mut().unwrap().entries[events].ty =
                    v14::StorageEntryType::Map {
                        hashers: vec![v14::StorageHasher::Identity],
                        key: sequence.into(),
                        value: sequence.into(),
                    }
            }
            2 => {
                metadata.types.types[sequence as usize].ty.type_def =
                    TypeDef::Primitive(TypeDefPrimitive::U64)
            }
            3 => {
                metadata.types.types[record as usize].ty.type_def =
                    TypeDef::Primitive(TypeDefPrimitive::U64)
            }
            4 | 15 | 16 => {
                let TypeDef::Variant(phase) = &mut metadata.types.types[phase as usize].ty.type_def
                else {
                    unreachable!()
                };
                phase.variants[0] = phase.variants[1].clone();
                if case != 15 {
                    phase.variants[0].index = 42;
                }
                if case == 4 {
                    phase.variants[0].name = "Other".into();
                }
            }
            5 => {
                metadata.types.types[phase as usize].ty.type_def =
                    TypeDef::Primitive(TypeDefPrimitive::U32)
            }
            6 => {
                metadata.types.types[event as usize].ty.type_def =
                    TypeDef::Primitive(TypeDefPrimitive::U32)
            }
            7 => {
                metadata.types.types[topics as usize].ty.type_def =
                    TypeDef::Primitive(TypeDefPrimitive::U32)
            }
            8 => {
                let TypeDef::Composite(record) =
                    &mut metadata.types.types[record as usize].ty.type_def
                else {
                    unreachable!()
                };
                record.fields.swap(0, 2);
            }
            14 => {
                let storage = metadata.pallets[system].storage.as_mut().unwrap();
                let mut duplicate = storage.entries[events].clone();
                duplicate.name = "Other".into();
                storage.entries.push(duplicate);
            }
            9..=13 => {
                let TypeDef::Variant(phase) = &mut metadata.types.types[phase as usize].ty.type_def
                else {
                    unreachable!()
                };
                let field =
                    phase.variants.iter().find(|variant| variant.index == 0).unwrap().fields[0]
                        .clone();
                let index = if case >= 12 { case - 11 } else { 0 };
                let fields = &mut phase
                    .variants
                    .iter_mut()
                    .find(|variant| variant.index == index)
                    .unwrap()
                    .fields;
                match case {
                    9 => fields[0].ty = topics.into(),
                    10 => fields.clear(),
                    11..=13 => fields.push(field),
                    _ => unreachable!(),
                }
            }
            _ => unreachable!(),
        }
        if matches!(case, 15 | 16) {
            let metadata = prepare(RuntimeMetadata::V14(metadata)).unwrap();
            assert_eq!(
                metadata.resolution().as_ref().unwrap().events,
                Err(Unread::Invalid("System.Events: portable schema is invalid".into()))
            );
            continue;
        }
        let expected = match case {
            0..=3 | 6 => Vec::new(),
            4 | 5 | 7..=13 => vec!["Events"],
            14 => vec!["Events", "Other"],
            _ => unreachable!(),
        };
        let mut versions = Vec::new();
        if case >= 9 {
            versions.push(metadata_v15(metadata.clone()));
        }
        versions.push(RuntimeMetadata::V14(metadata));
        for version in versions {
            let metadata = prepare(version).unwrap();
            let found = metadata.resolution().as_ref().unwrap().events.as_ref().unwrap();
            assert_eq!(
                found.iter().map(|entry| entry.name.as_str()).collect::<Vec<_>>(),
                expected,
                "case {case}"
            );
        }
    }
    let mut metadata = original.clone();

    for id in [sequence, record, phase, event, topics] {
        metadata.types.types[id as usize].ty.path.segments = vec!["Different".into()];
    }
    let TypeDef::Composite(record) = &mut metadata.types.types[record as usize].ty.type_def else {
        unreachable!()
    };
    for (index, field) in record.fields.iter_mut().enumerate() {
        field.name = Some(format!("field_{index}"));
        field.type_name = Some("Other".into());
    }
    let TypeDef::Variant(phase) = &mut metadata.types.types[phase as usize].ty.type_def else {
        unreachable!()
    };
    for variant in &mut phase.variants {
        variant.name = format!("Renamed{}", variant.index);
    }
    metadata.pallets[system].name = "DifferentPublicPalletName".into();
    let absent = prepare(RuntimeMetadata::V14(metadata.clone())).unwrap();
    assert_eq!(absent.resolution().as_ref().unwrap().outer.events, Vec::<u32>::new());
    let TypeDef::Variant(outer) = &mut metadata.types.types[event as usize].ty.type_def else {
        unreachable!()
    };
    outer.variants.iter_mut().find(|variant| variant.name == "System").unwrap().name =
        metadata.pallets[system].name.clone();
    assert_eq!(
        prepare(RuntimeMetadata::V14(metadata.clone()))
            .unwrap()
            .resolution()
            .as_ref()
            .unwrap()
            .event()
            .as_ref(),
        Some(&Entry::Main(
            Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
                .into_owned()
        ))
    );
    let storage = metadata.pallets[system].storage.as_mut().unwrap();
    storage.prefix = "OtherPhysicalPrefix".into();
    storage.entries[events].name = "OtherEntry".into();
    assert_eq!(
        prepare(RuntimeMetadata::V14(metadata))
            .unwrap()
            .resolution()
            .as_ref()
            .unwrap()
            .event()
            .as_ref(),
        Some(&Entry::Main(
            Entry::of(&frame_decode::storage::encode_storage_key_prefix(
                "OtherPhysicalPrefix",
                "OtherEntry"
            ))
            .into_owned()
        ))
    );
    let mut invalid = original.clone();
    invalid.pallets[system].storage.as_mut().unwrap().entries[events].ty =
        v14::StorageEntryType::Plain(u32::MAX.into());
    let missing = prepare(RuntimeMetadata::V14(invalid)).unwrap();
    missing_event_type(&missing);
    let RuntimeMetadata::V15(mut metadata) = metadata_v15(original) else { unreachable!() };
    metadata.outer_enums.event_enum_ty = sequence.into();
    assert_eq!(
        prepare(RuntimeMetadata::V15(metadata))
            .unwrap()
            .resolution()
            .as_ref()
            .unwrap()
            .event()
            .as_ref(),
        None
    );
    let RuntimeMetadata::V16(metadata) = &crate::support::finney_metadata().1.original().1 else {
        unreachable!()
    };
    let mut metadata = metadata.clone();
    let expected = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
            .into_owned(),
    );
    assert_eq!(
        prepare(RuntimeMetadata::V16(metadata.clone()))
            .unwrap()
            .resolution()
            .as_ref()
            .unwrap()
            .event()
            .as_ref(),
        Some(&expected)
    );
    assert_ne!(metadata.outer_enums.event_enum_ty, metadata.outer_enums.call_enum_ty);
    metadata.outer_enums.event_enum_ty = metadata.outer_enums.call_enum_ty;
    assert_eq!(
        prepare(RuntimeMetadata::V16(metadata))
            .unwrap()
            .resolution()
            .as_ref()
            .unwrap()
            .event()
            .as_ref(),
        None
    );
}

fn declared(
    metadata: RuntimeMetadata,
) -> (shukuzo_test_utils::directory::Scratch, std::sync::Arc<Store>) {
    let blob = shukuzo_test_support::runtime::metadata_code(
        1,
        1,
        RuntimeMetadataPrefixed(frame_metadata::META_RESERVED, metadata),
    );
    let states = [BTreeMap::from([(sp_storage::well_known_keys::CODE.to_vec(), blob)])];
    let (directory, store, _, _, _) = crate::code::history(&states, 0, serde_json::json!({}));
    assert_eq!(crate::code::close(&store).unwrap(), Some(0..=0));
    (directory, store)
}

#[test]
fn event_variants_not_wrapping_one_variant_keep_the_index_candidates() {
    let original = recorded_metadata();
    let (.., event, _) = event_types(&original);
    let TypeDef::Variant(outer) = &original.types.types[event as usize].ty.type_def else {
        unreachable!()
    };
    let wrapped = outer.variants[0].fields[0].ty.id;
    let primitive = original
        .types
        .types
        .iter()
        .find(|ty| ty.ty.type_def == TypeDef::Primitive(TypeDefPrimitive::U32))
        .unwrap()
        .id;
    let events = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
            .into_owned(),
    );
    let (_directory, store) = declared(RuntimeMetadata::V14(original.clone()));
    let account = "sp_core::crypto::AccountId32";
    let expected_rows = store
        .read_view()
        .declarations(Kind::Index, "", account, 0, &mut Charge::default())
        .unwrap();
    let [(_, Held::Typed { declared: Some((expected, _)), retained: _ })] =
        expected_rows.as_slice()
    else {
        panic!("expected a typed index declaration");
    };
    for case in 0..2 {
        let mut metadata = original.clone();
        let TypeDef::Variant(outer) = &mut metadata.types.types[event as usize].ty.type_def else {
            unreachable!()
        };
        let fields = &mut outer.variants[0].fields;
        if case == 0 {
            fields[0].ty = primitive.into();
        } else {
            fields.push(scale_info::Field {
                name: None,
                ty: wrapped.into(),
                type_name: None,
                docs: Vec::new(),
            });
        }
        // V15 names its outer event. V14 has to prove the wrapping relation.
        for is_v15 in [false, true] {
            let make = || {
                if is_v15 {
                    metadata_v15(metadata.clone())
                } else {
                    RuntimeMetadata::V14(metadata.clone())
                }
            };
            let prepared = prepare(make()).unwrap();
            assert_eq!(
                prepared.resolution().as_ref().unwrap().event().as_ref(),
                is_v15.then_some(&events),
                "case {case}"
            );
            let (_directory, store) = declared(make());
            let rows = store
                .read_view()
                .declarations(Kind::Storage, "System", "Events", 0, &mut Charge::default())
                .unwrap();
            assert!(
                matches!(rows.as_slice(), [(_, Held::Typed { declared: Some(_), retained: _ })]),
                "case {case}"
            );
            let candidates = store
                .read_view()
                .declarations(Kind::Index, "", account, 0, &mut Charge::default())
                .unwrap();
            let [(_, Held::Typed { declared: Some((resolved, _)), retained: _ })] =
                candidates.as_slice()
            else {
                panic!("case {case}: expected a typed index declaration");
            };
            assert_eq!(resolved, expected, "case {case}");
        }
    }
}

#[test]
fn declaration_projections_preserve_independent_error_boundaries() {
    let mut raw = recorded_metadata();
    let (system, events, ..) = event_types(&raw);
    let storage = raw.pallets[system].storage.as_mut().unwrap();
    let mut broken = storage.entries[events].clone();
    broken.name = "BrokenUnrelatedMap".into();
    broken.ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key: u32::MAX.into(),
        value: 0.into(),
    };
    storage.entries.insert(0, broken);
    let metadata = prepare(RuntimeMetadata::V14(raw.clone())).unwrap();
    let event = Entry::Main(
        Entry::of(&frame_decode::storage::encode_storage_key_prefix("System", "Events"))
            .into_owned(),
    );
    assert_eq!(metadata.resolution().as_ref().unwrap().event().as_ref(), Some(&event));
    let (_directory, store) = declared(RuntimeMetadata::V14(raw.clone()));
    let rows = store
        .read_view()
        .declarations(Kind::Storage, "System", "BrokenUnrelatedMap", 0, &mut Charge::default())
        .unwrap();
    assert!(
        matches!(
            rows.as_slice(),
            [(_, Held::Unread(reason))]
                if matches!(reason.as_ref(), Unread::Invalid(message) if message.contains(&u32::MAX.to_string()))
        ),
        "{rows:?}"
    );
    let (system, events, ..) = event_types(&raw);
    raw.pallets[system].storage.as_mut().unwrap().entries[events].ty =
        v14::StorageEntryType::Plain(u32::MAX.into());
    let missing = prepare(RuntimeMetadata::V14(raw)).unwrap();
    missing_event_type(&missing);
}
