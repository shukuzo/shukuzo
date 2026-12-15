use arrow::datatypes::DataType;
use parity_scale_codec::Compact;
use scale_info::{PortableRegistry, Registry, TypeDef, TypeInfo};

use crate::support::schema::{self, Declared};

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

#[test]
fn schema_compatibility_preserves_encoding() {
    let compare = |left: &Declared, right: &Declared, expected| {
        assert_eq!(left.wire == right.wire, expected);
        assert_eq!(right.wire == left.wire, expected);
    };
    let fixed = schema::schema::<u32>();
    assert_eq!(fixed.field.data_type(), &DataType::UInt32);
    compare(&fixed, &fixed, true);
    for (left, right) in [
        (fixed, schema::schema::<Compact<u32>>()),
        (schema::schema::<char>(), schema::schema::<String>()),
    ] {
        assert_eq!(left.field.data_type(), right.field.data_type());
        compare(&left, &right, false);
    }
    for (left, right) in [
        (schema::schema::<u32>(), schema::schema::<u64>()),
        (schema::schema::<Option<u8>>(), schema::schema::<Option<Option<u8>>>()),
        (schema::schema::<[u16; 1]>(), schema::schema::<Vec<u16>>()),
        (schema::schema::<[u8; 4]>(), schema::schema::<[u8; 5]>()),
    ] {
        compare(&left, &right, false);
    }

    let option = schema::schema::<Option<u8>>();
    let root = option.id;
    let mut custom = option.registry().clone();
    custom.types[root as usize].ty.path.segments = vec!["custom".into(), "Option".into()];
    compare(&option, &schema::from_registry(custom, root), false);

    let left = schema::schema::<Snapshot>();
    let root = left.id;
    let original = left.registry();
    let mut registry = original.clone();
    for ty in &mut registry.types {
        ty.ty.docs = vec!["Updated documentation".into()];
        ty.ty.type_params = vec![scale_info::TypeParameter { name: "Ignored".into(), ty: None }];
        if let TypeDef::Variant(value) = &mut ty.ty.type_def {
            value.variants.reverse();
        }
    }
    compare(&left, &schema::from_registry(registry, root), true);

    let mut registry = original.clone();
    let TypeDef::Composite(value) = &mut registry.types[root as usize].ty.type_def else {
        panic!("snapshot")
    };
    let change = value.fields[5].ty.id;
    value.fields[0].name = Some("renamed".into());
    compare(&left, &schema::from_registry(registry, root), false);
    let mut registry = original.clone();
    let TypeDef::Composite(value) = &mut registry.types[root as usize].ty.type_def else {
        panic!("snapshot")
    };
    value.fields.swap(0, 1);
    compare(&left, &schema::from_registry(registry, root), false);
    let mut registry = original.clone();
    let TypeDef::Variant(value) = &mut registry.types[change as usize].ty.type_def else {
        panic!("change")
    };
    value.variants[0].index = 42;
    compare(&left, &schema::from_registry(registry, root), false);

    for (declared, ty) in [
        (schema::schema::<Link>(), scale_info::meta_type::<Link>()),
        (schema::schema::<u32>(), scale_info::meta_type::<u32>()),
    ] {
        let mut registry = Registry::new();
        let _ = registry.register_type(&scale_info::meta_type::<u64>());
        let root = registry.register_type(&ty).id;
        let renumbered = schema::from_registry(registry.into(), root);
        assert_ne!(declared.id, renumbered.id);
        compare(&declared, &renumbered, true);
    }

    let mut registry = Registry::new();
    let root = registry.register_type(&scale_info::meta_type::<(u8, u16, ())>()).id;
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
    let left = schema::from_registry(registry.clone(), root);
    let booleans = schema::schema::<Vec<bool>>();
    for declared in [&left, &booleans] {
        assert!(
            matches!(declared.field.data_type(), DataType::List(field) if field.data_type() == &DataType::Boolean)
        );
    }
    compare(&left, &booleans, false);
    registry.types[order as usize].ty.path.segments = vec!["other".into(), "Lsb0".into()];
    compare(&left, &schema::from_registry(registry.clone(), root), true);
    registry.types[order as usize].ty.path.segments = vec!["Msb0".into()];
    compare(&left, &schema::from_registry(registry.clone(), root), false);
    registry.types[order as usize].ty.path.segments = vec!["Lsb0".into()];
    let TypeDef::BitSequence(value) = &mut registry.types[root as usize].ty.type_def else {
        panic!("bits")
    };
    value.bit_store_type = word.into();
    compare(&left, &schema::from_registry(registry, root), false);
}
