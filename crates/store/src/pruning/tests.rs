//! Index sources are derived from each runtime's metadata, so these tests exercise the one
//! derivation that closing, import and pruning share.

use crate::chain::extension::Extension;
use crate::pruning::{Count, Pruning, Request, indices};
use crate::{ErrorKind, StoreError, schema};
use frame_decode::storage::encode_storage_key_prefix;
use frame_metadata::{RuntimeMetadata, v14, v15, v16};
use scale_info::form::PortableForm;
use scale_info::{Path, TypeInfo, meta_type};
use shukuzo_core::merkle::Entry;
use std::collections::{BTreeMap, BTreeSet};

pub(crate) mod retention;

#[test]
fn pruning_display_names_all_or_its_window() {
    let count = core::num::NonZeroU32::new;
    for (states, blocks, expected) in [
        (None, None, "--state-pruning archive-canonical --blocks-pruning archive-canonical"),
        (count(1), None, "--state-pruning 1 --blocks-pruning archive-canonical"),
        (None, count(7), "--state-pruning archive-canonical --blocks-pruning 7"),
        (count(u32::MAX), count(1), "--state-pruning 4294967295 --blocks-pruning 1"),
    ] {
        assert_eq!(Pruning { states, blocks }.to_string(), expected);
    }
}

/// The record names both counts and is refused where it is the one-window record of an earlier
/// development layout, whatever that record held.
#[test]
fn pruning_record_holds_two_counts_and_refuses_the_one_window_record() {
    use parity_scale_codec::Encode as _;

    let count = core::num::NonZeroU32::new;
    for pruning in [
        Pruning { states: None, blocks: None },
        Pruning { states: count(256), blocks: None },
        Pruning { states: None, blocks: count(4) },
        Pruning { states: count(12), blocks: count(4) },
    ] {
        assert_eq!(Pruning::decode(&pruning.encode()).unwrap(), pruning);
    }
    let pruning = Pruning { states: count(256), blocks: count(4) };
    let bytes = [2, 1, 0, 1, 0, 0, 1, 4, 0, 0, 0];
    assert_eq!(pruning.encode(), bytes);
    assert_eq!(Pruning::decode(&bytes).unwrap(), pruning);
    let selected = Some(BTreeMap::from([(entry("First"), String::from("Public.First"))]));
    for earlier in [
        (None::<BTreeMap<Entry, String>>, None::<core::num::NonZeroU32>).encode(),
        (None::<BTreeMap<Entry, String>>, count(256)).encode(),
        (selected, count(1)).encode(),
        vec![2, 0, 1, 0, 0, 0, 0],
        vec![2, 0],
        vec![3, 1, 0, 1, 0, 0, 1, 4, 0, 0, 0],
        Vec::new(),
    ] {
        let refused = Pruning::decode(&earlier).unwrap_err();
        assert!(matches!(refused, StoreError::UnsupportedPruning), "{earlier:?}: {refused:?}");
        assert_eq!(refused.kind(), ErrorKind::Request);
    }
}

/// A request changes the counts it states and leaves the others as the store records them.
#[test]
fn pruning_request_keeps_the_counts_it_leaves_out() {
    let count = core::num::NonZeroU32::new;
    let stored = Pruning { states: count(256), blocks: count(1000) };
    assert_eq!(Request::default().over(&stored), stored);
    assert_eq!(
        Request { states: Count::stated(count(64)), blocks: Count::Stored }.over(&stored),
        Pruning { states: count(64), blocks: count(1000) }
    );
    assert_eq!(
        Request { states: Count::Stored, blocks: Count::All }.over(&stored),
        Pruning { states: count(256), blocks: None }
    );
    let whole = Pruning { states: None, blocks: count(3) };
    assert_eq!(Request::from(&whole).over(&stored), whole);
}

#[derive(TypeInfo)]
struct Key(#[expect(dead_code, reason = "the type only describes an index key")] [u8; 32]);

#[derive(TypeInfo)]
struct OtherKey(#[expect(dead_code, reason = "the type only describes an index key")] [u8; 32]);

fn type_path<T: TypeInfo>() -> Path<PortableForm> {
    Path { segments: T::type_info().path.segments.into_iter().map(String::from).collect() }
}

fn entry(name: &str) -> Entry {
    Entry::Main(Entry::of(&encode_storage_key_prefix("ActualStorage", name)).into_owned())
}

fn metadata() -> [RuntimeMetadata; 3] {
    let entries = [
        ("First", meta_type::<Key>(), vec![v14::StorageHasher::Identity]),
        ("Second", meta_type::<Key>(), vec![v14::StorageHasher::Twox64Concat]),
        ("Counted", meta_type::<Key>(), vec![v14::StorageHasher::Blake2_128Concat]),
        ("Opaque", meta_type::<Key>(), vec![v14::StorageHasher::Blake2_256]),
        ("Alias", meta_type::<OtherKey>(), vec![v14::StorageHasher::Identity]),
        (
            "Tuple",
            meta_type::<(u16, Key)>(),
            vec![v14::StorageHasher::Blake2_256, v14::StorageHasher::Twox64Concat],
        ),
        ("WholeTuple", meta_type::<(u16, Key)>(), vec![v14::StorageHasher::Identity]),
        (
            "Repeated",
            meta_type::<(Key, Key)>(),
            vec![v14::StorageHasher::Identity, v14::StorageHasher::Twox64Concat],
        ),
    ]
    .into_iter()
    .map(|(name, key, hashers)| v14::StorageEntryMetadata {
        name,
        modifier: v14::StorageEntryModifier::Default,
        ty: v14::StorageEntryType::Map { hashers, key, value: meta_type::<u32>() },
        default: vec![0; 4],
        docs: vec![],
    })
    .chain([v14::StorageEntryMetadata {
        name: "Counter",
        modifier: v14::StorageEntryModifier::Default,
        ty: v14::StorageEntryType::Plain(meta_type::<u32>()),
        default: vec![0; 4],
        docs: vec![],
    }])
    .collect();
    let v14 = v14::RuntimeMetadataV14::new(
        vec![v14::PalletMetadata {
            name: "DisplayName",
            storage: Some(v14::PalletStorageMetadata { prefix: "ActualStorage", entries }),
            calls: None,
            event: None,
            constants: vec![],
            error: None,
            index: 0,
        }],
        v14::ExtrinsicMetadata { ty: meta_type::<()>(), version: 4, signed_extensions: vec![] },
        meta_type::<()>(),
    );
    let outer_enums =
        v15::OuterEnums { call_enum_ty: v14.ty, event_enum_ty: v14.ty, error_enum_ty: v14.ty };
    let v15 = v15::RuntimeMetadataV15 {
        types: v14.types.clone(),
        pallets: v14
            .pallets
            .iter()
            .map(|pallet| v15::PalletMetadata {
                name: pallet.name.clone(),
                storage: pallet.storage.clone(),
                calls: None,
                event: None,
                constants: vec![],
                error: None,
                index: 0,
                docs: vec![],
            })
            .collect(),
        extrinsic: v15::ExtrinsicMetadata {
            version: 4,
            address_ty: v14.ty,
            call_ty: v14.ty,
            signature_ty: v14.ty,
            extra_ty: v14.ty,
            signed_extensions: vec![],
        },
        ty: v14.ty,
        apis: vec![],
        outer_enums: outer_enums.clone(),
        custom: v15::CustomMetadata { map: BTreeMap::new() },
    };
    let v16 = v16::RuntimeMetadataV16 {
        types: v14.types.clone(),
        pallets: v14
            .pallets
            .iter()
            .map(|pallet| v16::PalletMetadata {
                name: pallet.name.clone(),
                storage: pallet.storage.as_ref().map(|storage| v16::PalletStorageMetadata {
                    prefix: storage.prefix.clone(),
                    entries: storage
                        .entries
                        .iter()
                        .map(|entry| v16::StorageEntryMetadata {
                            name: entry.name.clone(),
                            modifier: entry.modifier.clone(),
                            ty: entry.ty.clone(),
                            default: entry.default.clone(),
                            docs: vec![],
                            deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
                        })
                        .collect(),
                }),
                calls: None,
                event: None,
                constants: vec![],
                error: None,
                associated_types: vec![],
                view_functions: vec![],
                index: 0,
                docs: vec![],
                deprecation_info: v16::ItemDeprecationInfo::NotDeprecated,
            })
            .collect(),
        extrinsic: v16::ExtrinsicMetadata {
            versions: vec![4],
            address_ty: v14.ty,
            call_ty: v14.ty,
            signature_ty: v14.ty,
            transaction_extensions_by_version: BTreeMap::new(),
            transaction_extensions: vec![],
        },
        apis: vec![],
        outer_enums,
        custom: v16::CustomMetadata { map: BTreeMap::new() },
    };
    [RuntimeMetadata::V14(v14), RuntimeMetadata::V15(v15), RuntimeMetadata::V16(v16)]
}

fn extension(aliases: Vec<BTreeSet<Path<PortableForm>>>) -> Extension {
    Extension::new(Vec::new(), None, aliases).unwrap()
}

type Sources = BTreeMap<Entry, BTreeMap<Entry, Vec<usize>>>;

fn sources(metadata: &RuntimeMetadata, extension: &Extension) -> Result<Sources, StoreError> {
    let pallets = schema::pallets(metadata)?.expect("portable metadata");
    let types = shukuzo_core::schema::registry(metadata).expect("portable metadata");
    let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(1 << 24).unwrap());
    indices(types, &pallets, extension, None, &mut budget.charge(0)?)
}

#[test]
fn index_sources_follow_metadata() {
    let aliased = extension(vec![BTreeSet::from([type_path::<Key>(), type_path::<OtherKey>()])]);
    for metadata in metadata() {
        assert_eq!(
            sources(&metadata, &aliased).unwrap(),
            BTreeMap::from([(
                Entry::Index(type_path::<Key>().min(type_path::<OtherKey>())),
                BTreeMap::from([
                    (entry("First"), vec![0]),
                    (entry("Second"), vec![0]),
                    (entry("Counted"), vec![0]),
                    (entry("Alias"), vec![0]),
                    (entry("Tuple"), vec![1]),
                    (entry("Repeated"), vec![0, 1]),
                    (Entry::Extrinsics, vec![]),
                ]),
            )])
        );
    }

    let plain = extension(vec![]);
    let [RuntimeMetadata::V14(mut metadata), _, _] = metadata() else { unreachable!() };
    let before = sources(&RuntimeMetadata::V14(metadata.clone()), &plain).unwrap();
    let storage = metadata.pallets[0].storage.as_mut().unwrap();
    let alias = storage.entries.iter().find(|entry| entry.name == "Alias").unwrap().ty.clone();
    storage.entries.iter_mut().find(|entry| entry.name == "First").unwrap().ty = alias;
    // reason: an upgrade that retypes a key moves its entry between indices.
    let after = sources(&RuntimeMetadata::V14(metadata.clone()), &plain).unwrap();
    assert!(before[&Entry::Index(type_path::<Key>())].contains_key(&entry("First")));
    assert!(!after[&Entry::Index(type_path::<Key>())].contains_key(&entry("First")));
    assert_eq!(
        after[&Entry::Index(type_path::<OtherKey>())],
        BTreeMap::from([
            (entry("First"), vec![0]),
            (entry("Alias"), vec![0]),
            (Entry::Extrinsics, vec![]),
        ])
    );
    metadata.pallets[0].storage.as_mut().unwrap().entries.retain(|entry| entry.name == "Repeated");
    // reason: one storage source indexes nothing.
    assert!(
        !sources(&RuntimeMetadata::V14(metadata), &plain)
            .unwrap()
            .contains_key(&Entry::Index(type_path::<Key>()))
    );
}

#[test]
fn index_sources_refuse_invalid_metadata() {
    let plain = extension(vec![]);
    for metadata in metadata() {
        let available = sources(&metadata, &plain).unwrap();
        for path in [
            type_path::<OtherKey>(),
            Path::default(),
            Path { segments: vec!["missing".into(), "Key".into()] },
        ] {
            assert!(!available.contains_key(&Entry::Index(path)));
        }
    }
    let [RuntimeMetadata::V14(mut invalid), _, _] = metadata() else { unreachable!() };
    let storage = invalid.pallets[0].storage.as_mut().unwrap();
    storage.entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity],
        key: u32::MAX.into(),
        value: invalid.ty,
    };
    assert!(
        matches!(sources(&RuntimeMetadata::V14(invalid.clone()), &plain), Err(ref error @ StoreError::ReadMetadata(_)) if error.kind() == ErrorKind::Source)
    );
    let storage = invalid.pallets[0].storage.as_mut().unwrap();
    storage.entries[0].ty = v14::StorageEntryType::Map {
        hashers: vec![v14::StorageHasher::Identity; 2],
        key: invalid.ty,
        value: invalid.ty,
    };
    assert!(
        matches!(sources(&RuntimeMetadata::V14(invalid), &plain), Err(ref error @ StoreError::ReadMetadata(_)) if error.kind() == ErrorKind::Source)
    );
    let [RuntimeMetadata::V14(mut invalid), _, _] = metadata() else { unreachable!() };
    let tuple = invalid
        .types
        .types
        .iter_mut()
        .find_map(|ty| {
            #[expect(
                clippy::wildcard_enum_match_arm,
                reason = "this match consumes an upstream enum"
            )]
            match &mut ty.ty.type_def {
                scale_info::TypeDef::Tuple(tuple) if tuple.fields.len() == 2 => Some(tuple),
                _ => None,
            }
        })
        .unwrap();
    tuple.fields[1] = u32::MAX.into();
    assert!(matches!(
        sources(&RuntimeMetadata::V14(invalid), &plain),
        Err(StoreError::UnknownType { id: u32::MAX })
    ));
}

#[test]
fn index_candidates_release_discarded_sources() {
    let selected = BTreeSet::from([Entry::Index(type_path::<OtherKey>())]);
    let extension = extension(vec![]);
    for metadata in metadata() {
        let pallets = schema::pallets(&metadata).unwrap().unwrap();
        let registry = shukuzo_core::schema::registry(&metadata).unwrap();
        let budget = std::sync::Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
        let before = budget.remaining_shared();
        let mut charge = budget.charge(0).unwrap();
        let candidates =
            indices(registry, &pallets, &extension, Some(&selected), &mut charge).unwrap();
        assert!(candidates.is_empty(), "a single source is not an index candidate");
        assert_eq!(charge.bytes(), 0, "discarded candidates retain no charge");
        assert_eq!(budget.remaining_shared(), before);

        let selected = BTreeSet::from([Entry::Index(type_path::<Key>())]);
        let kept = indices(registry, &pallets, &extension, Some(&selected), &mut charge).unwrap();
        let retained = charge.bytes();
        assert!(retained > 0);
        let mut all_charge = budget.charge(0).unwrap();
        let all = indices(registry, &pallets, &extension, None, &mut all_charge).unwrap();
        assert_eq!(all, kept);
        assert_eq!(all_charge.bytes(), retained);
        drop((all, kept));
        drop((all_charge, charge));
        assert_eq!(budget.remaining_shared(), before);
    }
}

#[test]
fn index_candidates_refuse_and_release_query_admission() {
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    let extension = extension(vec![]);
    for metadata in metadata() {
        let pallets = schema::pallets(&metadata).unwrap().unwrap();
        let registry = shukuzo_core::schema::registry(&metadata).unwrap();
        let parent = Arc::new(shukuzo_core::memory::Budget::new(1 << 20).unwrap());
        let limit = Arc::new(AtomicUsize::new(usize::MAX));
        let current = Arc::new(AtomicUsize::new(0));
        let budget = parent.child_with_reservation({
            let limit = Arc::clone(&limit);
            let current = Arc::clone(&current);
            move |bytes| {
                if bytes > limit.load(Ordering::Relaxed) {
                    return Err(shukuzo_core::memory::MemoryError::Exhausted);
                }
                current.store(bytes, Ordering::Relaxed);
                Ok(())
            }
        });
        let mut charge = budget.charge(0).unwrap();
        for maximum in [1, 2048] {
            limit.store(maximum, Ordering::Relaxed);
            assert_eq!(
                indices(registry, &pallets, &extension, None, &mut charge).unwrap_err().kind(),
                ErrorKind::Exhausted,
            );
            assert_eq!(charge.bytes(), 0);
            assert_eq!(current.load(Ordering::Relaxed), 0);
            assert_eq!(parent.remaining_shared(), parent.limit());
        }
        limit.store(usize::MAX, Ordering::Relaxed);
        let candidates = indices(registry, &pallets, &extension, None, &mut charge).unwrap();
        assert!(candidates.contains_key(&Entry::Index(type_path::<Key>())));
        assert!(charge.bytes() > 0);
        assert_eq!(current.load(Ordering::Relaxed), charge.bytes());
        assert_eq!(parent.remaining_shared(), parent.limit() - charge.bytes());
        drop(candidates);
        drop(charge);
        assert_eq!(current.load(Ordering::Relaxed), 0);
        assert_eq!(parent.remaining_shared(), parent.limit());
    }
}
