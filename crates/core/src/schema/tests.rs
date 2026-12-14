use std::sync::{Arc, Barrier};

use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::Encode as _;
use scale_info::{Registry, TypeDef, TypeInfo};
use sp_core::crypto::AccountId32;

use crate::error::ErrorKind;
use crate::schema::declaration::Tree;
use crate::schema::{Schema, SchemaError};

/// The identity of metadata whose outer enum values no assertion reads.
pub(crate) const IDENTITY: [u8; 32] = [0; 32];

pub(crate) fn metadata(registry: scale_info::PortableRegistry) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(frame_metadata::v14::RuntimeMetadataV14 {
            types: registry,
            pallets: Vec::new(),
            extrinsic: frame_metadata::v14::ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    ))
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only these recursive metadata declarations are selected")]
enum Left {
    End,
    Next(Box<Right>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only these recursive metadata declarations are selected")]
enum Right {
    End,
    Next(Box<Left>),
}

#[test]
fn concurrent_first_selections_share_one_mapping_of_each_type() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<Left>()).id;
    let runtime = Schema::try_new(metadata(registry.into()), &IDENTITY, &[]).unwrap();
    let expected = crate::schema::reachable(runtime.registry(), &[("value", root)]).unwrap().len();
    let barrier = Barrier::new(8);
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns concurrent first-selection callers"
    )]
    std::thread::scope(|scope| {
        let handles = (0..8)
            .map(|_| {
                let runtime = &runtime;
                let barrier = &barrier;
                scope.spawn(move || {
                    let _ = barrier.wait();
                    runtime.select(&[("value", root)]).unwrap()
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            assert!(Arc::ptr_eq(&runtime.mappings, &handle.join().unwrap().mappings));
        }
    });
    assert_eq!(runtime.mappings.iter().filter(|mapping| mapping.get().is_some()).count(), expected);
    assert_eq!(runtime.columns(), []);
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only this deliberately invalid metadata declaration is selected")]
struct Invalid {
    first: u32,
    second: u32,
}

#[test]
fn failed_mapping_initialization_retries_without_poisoning_other_roots() {
    let mut registry = Registry::new();
    let invalid = registry.register_type(&scale_info::meta_type::<Invalid>()).id;
    let scalar = registry.register_type(&scale_info::meta_type::<u8>()).id;
    let mut registry: scale_info::PortableRegistry = registry.into();
    let TypeDef::Composite(declaration) = &mut registry.types[invalid as usize].ty.type_def else {
        panic!("composite")
    };
    declaration.fields[1].name = declaration.fields[0].name.clone();
    let runtime = Schema::try_new(metadata(registry), &IDENTITY, &[]).unwrap();
    assert_eq!(runtime.tree(invalid), Err(SchemaError::DuplicateField { ty: invalid, index: 1 }));
    for attempt in 0..2 {
        let error = runtime.select(&[("bad", invalid)]).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Source, "attempt {attempt}");
        assert_eq!(
            error,
            SchemaError::DuplicateField { ty: invalid, index: 1 },
            "attempt {attempt}"
        );
    }
    assert!(runtime.mappings[invalid as usize].get().is_none());
    let good = runtime.select(&[("value", scalar)]).unwrap();
    assert_eq!(good.columns()[0].0, scalar);
}

#[test]
fn finney_declarations_and_extrinsics_share_one_mapping_owner() {
    let metadata = Arc::new(
        crate::scale::decode_all::<RuntimeMetadataPrefixed>(
            &shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale"),
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("protected Finney V16 metadata") };
    let declarations = native
        .pallets
        .iter()
        .flat_map(|pallet| {
            pallet.storage.iter().flat_map(move |storage| {
                storage.entries.iter().map(move |entry| {
                    native.storage_info(&pallet.name, &entry.name).unwrap().into_owned()
                })
            })
        })
        .collect::<Vec<_>>();
    let owner = Schema::try_new(Arc::clone(&metadata), &IDENTITY, &[]).unwrap();
    for info in &declarations {
        let crate::schema::SelectedStorage { schema: selected, hashers } =
            owner.clone().storage(info).unwrap();
        assert!(Arc::ptr_eq(&owner.mappings, &selected.mappings));
        assert_eq!(hashers, info.keys.iter().map(|key| key.hasher).collect::<Vec<_>>());
    }
    let [account] = owner.accounts()[..] else { panic!("one account") };
    let table = crate::extrinsic::table::Table::try_from_schema(&owner, Some(account)).unwrap();
    assert!(Arc::ptr_eq(&owner.mappings, &table.types().mappings));
    let mapped = || owner.mappings.iter().filter(|slot| slot.get().is_some()).count();
    let first = mapped();
    for info in &declarations {
        let _ = owner.clone().storage(info).unwrap();
    }
    let _ = crate::extrinsic::table::Table::try_from_schema(&owner, Some(account)).unwrap();
    assert_eq!(mapped(), first);
    println!("Finney declarations={} mapped_types={first}", declarations.len());
}

#[test]
fn mapping_owner_liveness_follows_clones_and_selections() {
    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<u32>()).id;
    let owner = Schema::try_new(metadata(registry.into()), &IDENTITY, &[]).unwrap();
    assert!(!owner.is_shared());
    let clone = owner.clone();
    assert!(owner.is_shared());
    assert!(clone.is_shared());
    drop(clone);
    assert!(!owner.is_shared());
    let selected = owner.select(&[("value", root)]).unwrap();
    assert!(owner.is_shared());
    drop(owner);
    assert!(!selected.is_shared());
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test uses this transparent metadata declaration as a template")]
struct Wrap(u32);

#[test]
fn storage_projection_preserves_original_nesting_boundary() {
    let mut registry = Registry::new();
    let wrapper = registry.register_type(&scale_info::meta_type::<Wrap>()).id;
    let list = registry.register_type(&scale_info::meta_type::<Vec<Option<u32>>>()).id;
    let registry: scale_info::PortableRegistry = registry.into();
    let TypeDef::Sequence(sequence) = &registry.types[list as usize].ty.type_def else {
        panic!("sequence")
    };
    let option = sequence.type_param.id;
    let template = registry.types[wrapper as usize].ty.clone();
    for (outer, inner, accepted) in [
        (59, 0, true),
        (60, 0, false),
        (0, 59, true),
        (0, 60, false),
        (30, 29, true),
        (30, 30, false),
    ] {
        let mut registry = registry.clone();
        let wrap = |registry: &mut scale_info::PortableRegistry, target: u32| {
            let id = registry.types.len() as u32;
            let mut ty = template.clone();
            let TypeDef::Composite(composite) = &mut ty.type_def else { panic!("newtype") };
            composite.fields[0].ty = target.into();
            registry.types.push(scale_info::PortableType { id, ty });
            id
        };
        let mut item = option;
        for _ in 0..inner {
            item = wrap(&mut registry, item);
        }
        let TypeDef::Sequence(sequence) = &mut registry.types[list as usize].ty.type_def else {
            panic!("sequence")
        };
        sequence.type_param = item.into();
        let mut root = list;
        for _ in 0..outer {
            root = wrap(&mut registry, root);
        }
        let metadata = metadata(registry);
        let original = Schema::try_new(Arc::clone(&metadata), &IDENTITY, &[("value", root)]);
        assert_eq!(original.is_ok(), accepted, "original outer={outer} inner={inner}");
        let projected = Schema::try_new(metadata, &IDENTITY, &[]).unwrap().storage(
            &frame_decode::storage::StorageInfo {
                keys: Vec::new().into(),
                value_id: root,
                default_value: None,
                use_old_v9_storage_hashers: false,
            },
        );
        assert_eq!(projected.is_ok(), accepted, "projection outer={outer} inner={inner}");
        match projected {
            Ok(crate::schema::SelectedStorage { schema: selected, hashers: _ }) => {
                assert_eq!(selected.columns()[0].0, root);
                assert_eq!(selected.columns()[0], original.unwrap().columns()[0]);
            }
            Err(error) => assert_eq!(error.kind(), ErrorKind::Exhausted),
        }
    }
}

#[test]
fn finney_fixed_point_fields_state_the_fractional_bits() {
    let metadata = Arc::new(
        crate::scale::decode_all::<RuntimeMetadataPrefixed>(
            &shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale"),
        )
        .unwrap(),
    );
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("protected Finney V16 metadata") };
    let schema =
        Schema::try_new(Arc::clone(&metadata), &IDENTITY, &[("narrow", 322), ("wide", 325)])
            .unwrap();
    assert_eq!(schema.columns().len(), 2);
    for ((id, field), fraction) in schema.columns().iter().zip(["32", "64"]) {
        let ty = native.types.resolve(*id).unwrap();
        assert_eq!(ty.path.segments, ["substrate_fixed", "FixedI128"]);
        let arrow::datatypes::DataType::Struct(fields) = field.data_type() else {
            panic!("{field:?}")
        };
        assert_eq!(fields.len(), 1);
        let bits = &fields[0];
        assert_eq!(bits.name(), "bits");
        assert_eq!(bits.data_type(), &arrow::datatypes::DataType::Decimal256(39, 0));
        assert_eq!(bits.metadata().get("width").map(String::as_str), Some("128"));
        assert_eq!(bits.metadata().get("signed").map(String::as_str), Some("true"));
        assert_eq!(bits.metadata()["fractional_bits"], fraction);
    }
}

#[test]
fn trees_have_no_registry_numbers() {
    let compile = |padding: scale_info::MetaType| {
        let mut registry = Registry::new();
        let _ = registry.register_type(&padding);
        let root = registry
            .register_type(&scale_info::meta_type::<(
                Option<AccountId32>,
                sp_runtime::ModuleError,
                Left,
            )>())
            .id;
        let schema = Schema::try_new(metadata(registry.into()), &IDENTITY, &[]).unwrap();
        let tree = schema.tree(root).unwrap();
        let Tree::Record(fields) = &tree.root else { panic!("tuple") };
        assert_eq!(fields[0].1, Tree::Option(Box::new(Tree::Account)));
        assert_eq!(fields[1].1, Tree::ModuleError);
        assert_eq!(fields[2].1, Tree::Recursive(0));
        assert_eq!(tree.definitions.len(), 2);
        for (index, name) in ["Left", "Right"].iter().enumerate() {
            let Tree::Named { path, inner } = &tree.definitions[index] else {
                panic!("named type")
            };
            assert!(path.to_string().ends_with(&format!("::{name}")));
            let Tree::Enum(arms) = inner.as_ref() else { panic!("recursive enum") };
            assert_eq!(arms[1].fields[0].1, Tree::Recursive(u32::from(index == 0)));
        }
        assert_eq!(
            schema.address(root).unwrap(),
            crate::schema::declaration::Address::One {
                path: "address._0".into(),
                id: schema.accounts()[0]
            }
        );
        let bytes = tree.encode();
        assert_eq!(
            crate::scale::decode_all::<crate::schema::declaration::Wire<Tree>>(&bytes).unwrap(),
            tree
        );
        (root, bytes)
    };
    let left = compile(scale_info::meta_type::<u32>());
    let right = compile(scale_info::meta_type::<(bool, u64)>());
    assert_ne!(left.0, right.0);
    assert_eq!(left.1, right.1);
}

#[test]
fn outer_trees_reference_the_runtime() {
    let metadata = crate::scale::decode_all::<RuntimeMetadataPrefixed>(
        &shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale"),
    )
    .unwrap();
    let schema = Schema::try_new(Arc::new(metadata), &IDENTITY, &[]).unwrap();
    let [Some(call), Some(event)] = schema.outer() else { panic!("both outer types") };
    assert_eq!(schema.tree(call).unwrap().root, Tree::OuterCall);
    assert_eq!(schema.tree(event).unwrap().root, Tree::OuterEvent);
}

#[test]
fn declaration_names_must_select_one_member_or_arm() {
    let mut registry = Registry::new();
    let record = registry.register_type(&scale_info::meta_type::<Invalid>()).id;
    let choice = registry.register_type(&scale_info::meta_type::<Left>()).id;
    let mut registry: scale_info::PortableRegistry = registry.into();
    let TypeDef::Composite(fields) = &mut registry.types[record as usize].ty.type_def else {
        panic!("record")
    };
    fields.fields[0].name = None;
    fields.fields[1].name = Some("_0".into());
    let TypeDef::Variant(arms) = &mut registry.types[choice as usize].ty.type_def else {
        panic!("enum")
    };
    arms.variants[0].name = "X".into();
    arms.variants[0].index = 7;
    arms.variants[1].name = "X".into();
    arms.variants[1].index = 9;
    let runtime = Schema::try_new(metadata(registry), &IDENTITY, &[]).unwrap();
    assert_eq!(runtime.tree(record), Err(SchemaError::DuplicateField { ty: record, index: 1 }));
    assert_eq!(runtime.tree(choice), Err(SchemaError::DuplicateVariant { ty: choice, index: 9 }));
}
