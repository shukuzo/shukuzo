use crate::support::schema::{from_registry, schema};

use arrow::datatypes::DataType;
use parity_scale_codec::Compact;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeDefPrimitive, TypeInfo, meta_type};

use shukuzo_core::schema::Schema;
use std::sync::Arc;

#[derive(TypeInfo)]
pub struct Link {
    pub value: u32,
    pub next: Option<Box<Self>>,
}

#[derive(TypeInfo)]
pub enum Change {
    #[codec(index = 7)]
    Present { amount: u32 },
    #[codec(index = 241)]
    Absent,
}

#[derive(TypeInfo)]
pub struct Snapshot {
    pub ordinary: u32,
    pub compact: Compact<u32>,
    pub sequence: Vec<u16>,
    pub array: [u8; 4],
    pub optional: Option<Option<u8>>,
    pub change: Change,
    pub recursive: Link,
}

fn declarations() -> (PortableRegistry, u32) {
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Snapshot>()).id;
    (registry.into(), root)
}

fn compare(left: &Schema, registry: PortableRegistry, root: u32, expected: bool) {
    let right = from_registry(registry, root);
    assert_eq!(left.compatible(&right), expected);
    assert_eq!(right.compatible(left), expected);
}

#[test]
fn schema_compatibility_preserves_encoding() {
    let ordinary = schema::<u32>();
    let compact = schema::<Compact<u32>>();
    assert_eq!(ordinary.columns()[0].1.data_type(), &DataType::UInt32);
    assert_eq!(ordinary.columns()[0].1.data_type(), compact.columns()[0].1.data_type());
    assert!(!ordinary.compatible(&compact));
    let mut registry = ordinary.registry().clone();
    registry.types[ordinary.columns()[0].0 as usize].ty.path.segments = vec!["Option".into()];
    compare(&ordinary, registry, ordinary.columns()[0].0, true);

    let left = schema::<Snapshot>();
    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<Snapshot>()).id;
    assert_eq!(root, left.columns()[0].0);
    let mut registry: PortableRegistry = registry.into();
    for ty in &mut registry.types {
        ty.ty.docs = vec!["Updated documentation".into()];
        ty.ty.type_params = vec![scale_info::TypeParameter { name: "Ignored".into(), ty: None }];
        if ty.ty.path.segments != ["Option"] {
            ty.ty.path.segments = vec!["renamed".into(), "Type".into()];
        }
        if let TypeDef::Variant(value) = &mut ty.ty.type_def {
            value.variants.reverse();
        }
    }
    compare(&left, registry, root, true);

    let (original, root) = declarations();
    // reason: `Link` and its `Option<Box<Link>>` form the recursive group; a value of it is its
    // SCALE bytes and carries its own metadata identity, so a change inside the group keeps the
    // column's shape, exactly as a call or event does.
    let link = original
        .types
        .iter()
        .find(|ty| ty.ty.path.segments.last().is_some_and(|name| name == "Link"))
        .unwrap()
        .id;
    let recursive = |id: u32| {
        id == link
            || original.types[id as usize]
                .ty
                .type_params
                .first()
                .is_some_and(|parameter| parameter.ty.is_some_and(|ty| ty.id == link))
    };
    for id in 0..original.types.len() {
        let mut registry = original.clone();
        match &mut registry.types[id].ty.type_def {
            TypeDef::Primitive(value) => {
                #[expect(
                    clippy::wildcard_enum_match_arm,
                    reason = "this match consumes an upstream enum"
                )]
                let changed = match value {
                    TypeDefPrimitive::U32 => TypeDefPrimitive::U64,
                    TypeDefPrimitive::U16 => TypeDefPrimitive::U32,
                    TypeDefPrimitive::U8 => TypeDefPrimitive::U16,
                    other => panic!("unexpected primitive {other:?}"),
                };
                *value = changed;
            }
            TypeDef::Composite(value) => {
                value.fields[0].name = Some("different".into());
            }
            TypeDef::Variant(value) => {
                if original.types[id].ty.path.segments == ["Option"] {
                    registry.types[id].ty.path.segments = vec!["custom".into(), "Option".into()];
                } else {
                    value.variants[0].index = 42;
                }
            }
            TypeDef::Sequence(value) => {
                registry.types[id].ty.type_def =
                    scale_info::TypeDefArray { len: 1, type_param: value.type_param }.into();
            }
            TypeDef::Array(value) => value.len += 1,
            TypeDef::Compact(value) => {
                registry.types[id].ty.type_def = scale_info::TypeDefComposite {
                    fields: vec![scale_info::Field {
                        name: None,
                        ty: value.type_param,
                        type_name: None,
                        docs: Vec::new(),
                    }],
                }
                .into();
            }
            other @ TypeDef::Tuple(_) | other @ TypeDef::BitSequence(_) => {
                panic!("unexpected declaration {other:?}")
            }
        }
        compare(&left, registry, root, recursive(id as u32));
    }
    let (mut registry, root) = declarations();
    let TypeDef::Composite(value) = &mut registry.types[root as usize].ty.type_def else {
        panic!("snapshot")
    };
    value.fields.swap(0, 1);
    compare(&left, registry, root, false);
    let renamed = Schema::new(
        crate::support::schema::metadata::metadata(Arc::new(original)),
        &crate::support::schema::IDENTITY,
        &[("renamed", root)],
    )
    .unwrap();
    assert!(!left.compatible(&renamed));
}

#[test]
fn recursive_values_are_compatible_whatever_their_portable_ids() {
    let left = schema::<Link>();
    let mut registry = Registry::new();
    let _ = registry.register_type(&meta_type::<u64>());
    let root = registry.register_type(&meta_type::<Link>()).id;
    let right = from_registry(registry.into(), root);
    assert_ne!(left.columns()[0].0, right.columns()[0].0);
    assert!(left.compatible(&right));

    let left = schema::<u32>();
    let mut registry = Registry::new();
    let _ = registry.register_type(&meta_type::<u64>());
    let root = registry.register_type(&meta_type::<u32>()).id;
    let right = from_registry(registry.into(), root);
    assert!(left.compatible(&right));

    let mut registry = Registry::new();
    let link = registry.register_type(&meta_type::<Link>()).id;
    let mut registry: PortableRegistry = registry.into();
    let original = registry.clone();
    let offset = registry.types.len() as u32;
    for mut ty in original.types {
        ty.id += offset;
        #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
        match &mut ty.ty.type_def {
            TypeDef::Composite(value) => {
                for field in &mut value.fields {
                    field.ty = (field.ty.id + offset).into();
                }
            }
            TypeDef::Variant(value) => {
                for field in value.variants.iter_mut().flat_map(|variant| &mut variant.fields) {
                    field.ty = (field.ty.id + offset).into();
                }
            }
            TypeDef::Primitive(_) => {}
            other => panic!("unexpected link declaration {other:?}"),
        }
        registry.types.push(ty);
    }
    let registry = Arc::new(registry);

    let left = Schema::new(
        crate::support::schema::metadata::metadata(Arc::clone(&registry)),
        &crate::support::schema::IDENTITY,
        &[("a", link), ("b", link), ("c", link + offset)],
    )
    .unwrap();
    let right = Schema::new(
        crate::support::schema::metadata::metadata(registry),
        &crate::support::schema::IDENTITY,
        &[("a", link), ("b", link + offset), ("c", link + offset)],
    )
    .unwrap();
    assert!(left.compatible(&right));
    assert!(right.compatible(&left));
}

#[test]
fn fixed_and_compact_integers_are_incompatible() {
    let (fixed, compact) = (schema::<u32>(), schema::<Compact<u32>>());
    assert!(fixed.compatible(&fixed));
    assert!(!fixed.compatible(&compact));
    assert!(!compact.compatible(&fixed));
}

#[test]
fn same_arrow_containers_keep_their_wire_distinctions() {
    let characters = schema::<char>();
    let strings = schema::<String>();
    assert_eq!(characters.columns()[0].1.data_type(), strings.columns()[0].1.data_type());
    assert!(!characters.compatible(&strings));

    let mut registry = Registry::new();
    let root = registry.register_type(&meta_type::<(u8, u16, ())>()).id;
    let mut registry: PortableRegistry = registry.into();
    let TypeDef::Tuple(tuple) = &registry.types[root as usize].ty.type_def else { panic!("tuple") };
    let byte = tuple.fields[0].id;
    let word = tuple.fields[1].id;
    let order = tuple.fields[2].id;
    registry.types[order as usize].ty.path.segments =
        vec!["bitvec".into(), "order".into(), "Lsb0".into()];
    registry.types[root as usize].ty.type_def = scale_info::TypeDefBitSequence {
        bit_store_type: byte.into(),
        bit_order_type: order.into(),
    }
    .into();
    let left = from_registry(registry.clone(), root);
    let booleans = schema::<Vec<bool>>();
    for schema in [&left, &booleans] {
        assert!(
            matches!(schema.columns()[0].1.data_type(), DataType::List(field) if field.data_type() == &DataType::Boolean)
        );
    }
    assert!(!left.compatible(&booleans));
    registry.types[order as usize].ty.path.segments = vec!["other".into(), "Lsb0".into()];
    compare(&left, registry.clone(), root, true);
    registry.types[order as usize].ty.path.segments = vec!["Msb0".into()];
    compare(&left, registry.clone(), root, false);
    registry.types[order as usize].ty.path.segments = vec!["Lsb0".into()];
    let TypeDef::BitSequence(value) = &mut registry.types[root as usize].ty.type_def else {
        panic!("bits")
    };
    value.bit_store_type = word.into();
    compare(&left, registry, root, false);
}
