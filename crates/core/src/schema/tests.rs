use std::sync::Arc;

use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode as _;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeInfo};
use sp_core::crypto::AccountId32;

use crate::error::ErrorKind;
use crate::schema::SchemaError;
use crate::schema::declaration::{Runtime, Tree};

pub(crate) fn metadata(registry: PortableRegistry) -> Arc<RuntimeMetadataPrefixed> {
    Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V14(v14::RuntimeMetadataV14 {
            types: registry,
            pallets: Vec::new(),
            extrinsic: v14::ExtrinsicMetadata {
                ty: 0.into(),
                version: 4,
                signed_extensions: Vec::new(),
            },
            ty: 0.into(),
        }),
    ))
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only this recursive shape is registered")]
enum Left {
    End,
    Next(Box<Right>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only this recursive shape is registered")]
enum Right {
    End,
    Next(Box<Left>),
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "only this deliberately invalid metadata declaration is selected")]
struct Invalid {
    first: u32,
    second: u32,
}

#[test]
fn failed_tree_compilation_refuses_invalid_root_without_affecting_other_roots() {
    let mut registry = Registry::new();
    let invalid = registry.register_type(&scale_info::meta_type::<Invalid>()).id;
    let scalar = registry.register_type(&scale_info::meta_type::<u8>()).id;
    let mut registry: PortableRegistry = registry.into();
    let TypeDef::Composite(declaration) = &mut registry.types[invalid as usize].ty.type_def else {
        panic!("composite")
    };
    declaration.fields[1].name = declaration.fields[0].name.clone();
    let meta = metadata(registry);
    let declared = Runtime::read(&meta.1).unwrap();
    let error = declared.tree(invalid).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Source);
    assert_eq!(error, SchemaError::DuplicateField { ty: invalid, index: 1 });
    assert_eq!(
        declared.tree(scalar).unwrap().root,
        Tree::Primitive(scale_info::TypeDefPrimitive::U8)
    );
}

#[derive(TypeInfo)]
#[expect(dead_code, reason = "the test uses this transparent metadata declaration as a template")]
struct Wrap(u32);

#[test]
fn tree_compilation_enforces_nesting_boundary() {
    let mut registry = Registry::new();
    let wrapper = registry.register_type(&scale_info::meta_type::<Wrap>()).id;
    let list = registry.register_type(&scale_info::meta_type::<Vec<Option<u32>>>()).id;
    let registry: PortableRegistry = registry.into();
    let TypeDef::Sequence(sequence) = &registry.types[list as usize].ty.type_def else {
        panic!("sequence")
    };
    let option = sequence.type_param.id;
    let template = registry.types[wrapper as usize].ty.clone();
    for (outer, inner, accepted) in [
        (61, 0, true),
        (62, 0, false),
        (0, 61, true),
        (0, 62, false),
        (31, 30, true),
        (31, 31, false),
    ] {
        let mut registry = registry.clone();
        let wrap = |registry: &mut PortableRegistry, target: u32| {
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
        let meta = metadata(registry);
        let runtime = Runtime::read(&meta.1).unwrap();
        let compiled = runtime.tree(root);
        assert_eq!(compiled.is_ok(), accepted, "outer={outer} inner={inner}");
        if let Err(error) = compiled {
            assert_eq!(error.kind(), ErrorKind::Exhausted);
        }
    }
}

#[test]
fn finney_fixed_point_fields_keep_declared_bits_without_metadata() {
    let metadata = crate::scale::decode_all::<RuntimeMetadataPrefixed>(
        &shukuzo_test_utils::vectors::protected("shapes/finney/metadata.scale"),
    )
    .unwrap();
    let RuntimeMetadata::V16(native) = &metadata.1 else { panic!("protected Finney V16 metadata") };
    let runtime = Runtime::read(&metadata.1).unwrap();
    for id in [322_u32, 325] {
        let ty = native.types.resolve(id).unwrap();
        assert_eq!(ty.path.segments, ["substrate_fixed", "FixedI128"]);
        let wire = runtime.tree(id).unwrap();
        let mut charge = crate::memory::Charge::default();
        let declared =
            crate::schema::alignment::Declaration::bound("value", &(&wire).into(), &mut charge)
                .unwrap();
        let domain =
            crate::schema::alignment::Domain::new_charged(&[declared], &mut charge).unwrap();
        let arrow::datatypes::DataType::Struct(bound_fields) = domain.field().data_type() else {
            panic!("{:?}", domain.field())
        };
        assert_eq!(bound_fields.len(), 1);
        assert_eq!(bound_fields[0].name(), "bits");
        assert_eq!(bound_fields[0].data_type(), &arrow::datatypes::DataType::Decimal256(39, 0));
        assert!(bound_fields[0].metadata().is_empty(), "{:?}", bound_fields[0].metadata());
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
        let meta = metadata(registry.into());
        let runtime = Runtime::read(&meta.1).unwrap();
        let tree = runtime.tree(root).unwrap();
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
            crate::schema::declaration::Compiler::new(&runtime).address(root).unwrap().1,
            crate::schema::declaration::Address::One {
                path: "address._0".into(),
                id: runtime.accounts()[0]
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
    let runtime = Runtime::read(&metadata.1).unwrap();
    let [Some(call), Some(event)] = runtime.outer() else { panic!("both outer types") };
    assert_eq!(runtime.tree(call).unwrap().root, Tree::OuterCall);
    assert_eq!(runtime.tree(event).unwrap().root, Tree::OuterEvent);
}

#[test]
fn declaration_names_must_select_one_member_or_arm() {
    let mut registry = Registry::new();
    let record = registry.register_type(&scale_info::meta_type::<Invalid>()).id;
    let choice = registry.register_type(&scale_info::meta_type::<Left>()).id;
    let mut registry: PortableRegistry = registry.into();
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
    let meta = metadata(registry);
    let runtime = Runtime::read(&meta.1).unwrap();
    assert_eq!(runtime.tree(record), Err(SchemaError::DuplicateField { ty: record, index: 1 }));
    assert_eq!(runtime.tree(choice), Err(SchemaError::DuplicateVariant { ty: choice, index: 9 }));
}
