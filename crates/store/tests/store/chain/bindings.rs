use crate::support::executor;
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14, v15};
use parity_scale_codec::{DecodeAll as _, Encode as _};
use rayon::ThreadPoolBuilder;
use scale_info::{TypeDef, TypeDefPrimitive};
use shukuzo_core::merkle::Entry;
use shukuzo_store::pruning::Pruning;
use shukuzo_store::runtime::{Code, Metadata};
use shukuzo_store::schema::timestamp;
use shukuzo_store::{ErrorKind, Store, StoreError};
use shukuzo_test_utils::vectors::protected;
use std::collections::BTreeMap;
use std::sync::Arc;

fn binding() -> ([u8; 32], TypeDefPrimitive) {
    (encode_storage_key_prefix("Timestamp", "Now"), TypeDefPrimitive::U64)
}

fn recorded_metadata() -> v14::RuntimeMetadataV14 {
    static METADATA: std::sync::LazyLock<v14::RuntimeMetadataV14> =
        std::sync::LazyLock::new(|| {
            let bytes = protected(
                "runtime/47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f.metadata",
            );
            let RuntimeMetadata::V14(metadata) =
                RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap().1
            else {
                unreachable!()
            };
            metadata
        });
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
    Metadata::new(&RuntimeMetadataPrefixed(frame_metadata::META_RESERVED, metadata).encode())
}

fn prepare_timestamp(metadata: &RuntimeMetadata) -> Result<TypeDefPrimitive, StoreError> {
    timestamp::prepare(metadata, &binding())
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
    let expected =
        Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned());
    let executor = executor();
    // These include Finney and Asset Hub runtime metadata without creating a parachain Store.
    for (name, has_timestamp) in [
        ("47f71ceaefa492ccd4aa4f795a4b6f612c37377ba9abd064d74602035ef1229f", true),
        ("739c4e2fd73553e1f28e3eb3559111ffc78b19067d371af24a28d036460c8c77", true),
        ("62631e64fcf53d18e4064adea71a556aeff18519d8c8a5d71711e1e1b3ab2fcc", false),
        ("1465b45cc42bd7347a5d792092abfff3fbea88d0624679534a0dc3abe8c37175", true),
    ] {
        let bytes = protected(format!("runtime/{name}.blob"));
        let metadata = Code::new(&bytes, &executor).unwrap().metadata().unwrap();
        assert_eq!(metadata.events(), Some(&expected), "runtime {name}");
        if has_timestamp {
            assert_eq!(
                timestamp::prepare(&metadata.original().1, &binding()).unwrap(),
                TypeDefPrimitive::U64
            );
        } else {
            assert!(
                matches!(prepare_timestamp(&metadata.original().1), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata))
            );
        }
    }
    let (_, metadata) = crate::support::finney_metadata();
    assert_eq!(metadata.original().1.version(), 16);
    assert_eq!(metadata.events(), Some(&expected));
    assert_eq!(
        timestamp::prepare(&metadata.original().1, &binding()).unwrap(),
        TypeDefPrimitive::U64
    );
    let metadata = prepare(metadata_v15(recorded_metadata())).unwrap();
    assert_eq!(metadata.events(), Some(&expected));
    assert_eq!(
        timestamp::prepare(&metadata.original().1, &binding()).unwrap(),
        TypeDefPrimitive::U64
    );
    for name in [
        "37a9655b95082a5bf9e7edcbdb0c4d2972bae0b5cc58bdebdc7c41b64fca20fe",
        "e93ca5a470e38164262c423d5d5338c09bc63d8d0f495e874f4ba0eeeca5fb3b",
    ] {
        let bytes = protected(format!("runtime/{name}.metadata"));
        let metadata =
            prepare(RuntimeMetadataPrefixed::decode_all(&mut bytes.as_slice()).unwrap().1).unwrap();
        assert_eq!(metadata.events(), None);
        assert!(
            matches!(prepare_timestamp(&metadata.original().1), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata))
        );
    }
}

#[test]
fn ambiguous_event_shape_selects_no_event_entry() {
    let mut metadata = recorded_metadata();
    let (system, events, ..) = event_types(&metadata);
    let storage = metadata.pallets[system].storage.as_mut().unwrap();
    let mut duplicate = storage.entries[events].clone();
    duplicate.name = "Other".into();
    storage.entries.push(duplicate);
    for metadata in [RuntimeMetadata::V14(metadata.clone()), metadata_v15(metadata)] {
        assert_eq!(prepare(metadata).unwrap().events(), None);
    }
}

#[test]
fn event_selection_ignores_type_and_field_names() {
    let mut metadata = recorded_metadata();
    let (system, events, sequence, record, phase, event, topics) = event_types(&metadata);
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
        variant.name = "Renamed".into();
    }
    metadata.pallets[system].name = "DifferentPublicPalletName".into();
    assert_eq!(
        prepare(RuntimeMetadata::V14(metadata.clone())).unwrap().events(),
        Some(&Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned()))
    );
    let storage = metadata.pallets[system].storage.as_mut().unwrap();
    storage.prefix = "OtherPhysicalPrefix".into();
    storage.entries[events].name = "OtherEntry".into();
    assert_eq!(
        prepare(RuntimeMetadata::V14(metadata)).unwrap().events(),
        Some(&Entry::Main(
            Entry::of(&encode_storage_key_prefix("OtherPhysicalPrefix", "OtherEntry")).into_owned()
        ))
    );
}

#[test]
fn event_selection_requires_scale_shape_and_outer_enum() {
    let original = recorded_metadata();
    let (system, events, sequence, record, phase, event, topics) = event_types(&original);
    for case in 0..14 {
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
            4 => {
                let TypeDef::Variant(phase) = &mut metadata.types.types[phase as usize].ty.type_def
                else {
                    unreachable!()
                };
                phase.variants[0] = phase.variants[1].clone();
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
        if case >= 9 {
            assert_eq!(
                prepare(metadata_v15(metadata.clone())).unwrap().events(),
                None,
                "V15 case {case}"
            );
        }
        assert_eq!(prepare(RuntimeMetadata::V14(metadata)).unwrap().events(), None, "case {case}");
    }
    let mut invalid = original.clone();
    invalid.pallets[system].storage.as_mut().unwrap().entries[events].ty =
        v14::StorageEntryType::Plain(u32::MAX.into());
    assert!(
        matches!(prepare(RuntimeMetadata::V14(invalid)), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnknownType { id: u32::MAX }))
    );
    let RuntimeMetadata::V15(mut metadata) = metadata_v15(original) else { unreachable!() };
    metadata.outer_enums.event_enum_ty = sequence.into();
    assert_eq!(prepare(RuntimeMetadata::V15(metadata)).unwrap().events(), None);
    let RuntimeMetadata::V16(metadata) = &crate::support::finney_metadata().1.original().1 else {
        unreachable!()
    };
    let mut metadata = metadata.clone();
    let expected =
        Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned());
    assert_eq!(prepare(RuntimeMetadata::V16(metadata.clone())).unwrap().events(), Some(&expected));
    assert_ne!(metadata.outer_enums.event_enum_ty, metadata.outer_enums.call_enum_ty);
    metadata.outer_enums.event_enum_ty = metadata.outer_enums.call_enum_ty;
    assert_eq!(prepare(RuntimeMetadata::V16(metadata)).unwrap().events(), None);
}

#[test]
fn timestamp_binding_requires_one_plain_primitive() {
    let original = recorded_metadata();
    let pallet =
        original.pallets.iter().position(|candidate| candidate.name == "Timestamp").unwrap();
    for case in 0..5 {
        let mut metadata = original.clone();
        let storage = metadata.pallets[pallet].storage.as_mut().unwrap();
        match case {
            0 => storage.entries.clear(),
            1 => storage.entries.push(storage.entries[0].clone()),
            2 => storage.entries[0].ty = v14::StorageEntryType::Plain(0.into()),
            3 => storage.entries[0].name = "Other".into(),
            4 => {
                storage.entries[0].ty = v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Identity],
                    key: 0.into(),
                    value: 0.into(),
                }
            }
            _ => unreachable!(),
        }
        let cached = prepare(RuntimeMetadata::V14(metadata.clone())).unwrap();
        assert!(
            matches!(cached.timestamp(&binding()), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata))
        );
        assert!(
            matches!(prepare_timestamp(&RuntimeMetadata::V14(metadata)), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnsupportedMetadata)),
            "case {case}"
        );
    }
    let mut invalid = original;
    invalid.pallets[pallet].storage.as_mut().unwrap().entries[0].ty =
        v14::StorageEntryType::Plain(u32::MAX.into());
    assert!(
        matches!(prepare_timestamp(&RuntimeMetadata::V14(invalid)), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnknownType { id: u32::MAX }))
    );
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
    let events =
        Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned());
    let directory = shukuzo_test_utils::directory::scratch();
    let store = Store::open(
        directory.path(),
        crate::chain::new(&serde_json::to_vec(&crate::chain::document()).unwrap()).unwrap().0,
        Vec::new(),
        Some(Pruning::default()),
        shukuzo_store::Resources {
            hasher: shukuzo_store::SeedableRandomState::fixed(),
            pools: shukuzo_store::Pools {
                state: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                closing: Arc::new(ThreadPoolBuilder::new().num_threads(1).build().unwrap()),
                sync: shukuzo_store::sync::testing::observed,
            },
            budgets: shukuzo_store::Budgets {
                cache_bytes: 64 << 20,
                open_files: crate::OPEN_FILES,
            },
        },
        None,
        &crate::RANDOMNESS,
    )
    .unwrap();
    let (expected, _charge) = store
        .indices(&prepare(RuntimeMetadata::V14(original.clone())).unwrap(), None, None)
        .unwrap();
    assert!(!expected.is_empty());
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
        // reason: an occurrence of a variant that does not wrap one variant type has no index
        // row; the event entry stays a source of every index.
        for metadata in [RuntimeMetadata::V14(metadata.clone()), metadata_v15(metadata)] {
            let metadata = prepare(metadata).unwrap();
            assert_eq!(metadata.events(), Some(&events), "case {case}");
            assert!(store.storage(&metadata, &events).unwrap().is_some());
            let (candidates, _charge) = store.indices(&metadata, None, None).unwrap();
            assert_eq!(
                candidates.keys().collect::<Vec<_>>(),
                expected.keys().collect::<Vec<_>>(),
                "case {case}"
            );
            for sources in candidates.values() {
                assert_eq!(sources.get(&events), Some(&Vec::new()), "case {case}");
            }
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
    let event = Entry::Main(Entry::of(&encode_storage_key_prefix("System", "Events")).into_owned());
    assert_eq!(metadata.events(), Some(&event));
    assert_eq!(
        timestamp::prepare(&metadata.original().1, &binding()).unwrap(),
        TypeDefPrimitive::U64
    );
    assert_eq!(metadata.timestamp(&binding()).unwrap(), TypeDefPrimitive::U64);
    let error = shukuzo_store::schema::pallets(&metadata.original().1).err().unwrap();
    assert!(
        matches!(&error, StoreError::ReadMetadata(source) if matches!(**source, frame_decode::storage::StorageInfoError::StorageTypeNotFound { id, entry_name: _, pallet_name: _ } if id == u32::MAX)),
        "{error:?}"
    );
    let (system, events, ..) = event_types(&raw);
    raw.pallets[system].storage.as_mut().unwrap().entries[events].ty =
        v14::StorageEntryType::Plain(u32::MAX.into());
    assert_eq!(
        timestamp::prepare(&RuntimeMetadata::V14(raw.clone()), &binding()).unwrap(),
        TypeDefPrimitive::U64
    );
    assert!(
        matches!(prepare(RuntimeMetadata::V14(raw)), Err(error) if error.kind() == ErrorKind::Source && matches!(error, StoreError::UnknownType { id: u32::MAX }))
    );
}
