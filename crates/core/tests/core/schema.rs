mod catalog;

use core::assert_matches;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Encode};
use scale_info::{PortableRegistry, PortableType, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::SchemaError;
use shukuzo_core::schema::alignment::AlignmentError;
use shukuzo_core::schema::declaration::{Runtime, Tree};

use crate::support::decode;
use crate::support::schema::{self, Declared, metadata};

fn registry<T: TypeInfo + 'static>() -> (PortableRegistry, u32) {
    let mut registry = Registry::new();
    let id = registry.register_type(&scale_info::meta_type::<T>()).id;
    (registry.into(), id)
}

fn fields(field: &Field) -> &Fields {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match field.data_type() {
        DataType::Struct(fields) => fields,
        data => panic!("expected struct, got {data:?}"),
    }
}

fn enum_fields(field: &Field) -> &Fields {
    let columns = fields(field);
    assert_eq!(columns[0].name(), "tag");
    assert_eq!(columns[0].data_type(), &DataType::Utf8View);
    assert!(columns.iter().all(|column| column.metadata().is_empty()));
    columns
}

#[derive(TypeInfo)]
pub struct Amount(pub u128);

#[derive(TypeInfo)]
pub struct Record {
    pub amount: Amount,
    pub optional: Option<bool>,
}

#[derive(TypeInfo)]
pub enum Sparse {
    #[codec(index = 3)]
    Unit,
    #[codec(index = 129)]
    Optional(Option<Option<()>>),
    #[codec(index = 255)]
    Number(u128),
}

#[derive(TypeInfo)]
pub struct Node {
    pub value: u16,
    pub next: Option<Box<Self>>,
    pub children: Vec<Self>,
}

#[derive(TypeInfo)]
pub enum Branch {
    End,
    Next(Box<Self>),
}

#[derive(TypeInfo)]
pub enum Left {
    End,
    Next(Box<Right>),
}

#[derive(TypeInfo)]
pub struct Right {
    pub value: u128,
    pub next: Option<Box<Left>>,
}

#[test]
fn container_contract_pinned() {
    let (scalars, id) =
        registry::<(bool, u8, u16, u32, u64, i8, i16, i32, i64, u128, i128, char, String)>();
    let declared = schema::from_registry(scalars.clone(), id);
    assert_eq!(declared.registry(), &scalars);
    let columns = fields(&declared.field);
    let expected = [
        DataType::Boolean,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::Decimal256(39, 0),
        DataType::Decimal256(39, 0),
        DataType::Utf8View,
        DataType::Utf8View,
    ];
    for (index, (column, expected)) in columns.iter().zip(expected).enumerate() {
        assert_eq!(column.name(), &format!("_{index}"));
        assert_eq!(column.data_type(), &expected);
        assert!(column.metadata().is_empty());
    }
    for primitive in [TypeDefPrimitive::U256, TypeDefPrimitive::I256] {
        let (mut registry, id) = registry::<u128>();
        registry.types[id as usize].ty.type_def = primitive.into();
        let declared = schema::from_registry(registry, id);
        assert_eq!(declared.field.data_type(), &DataType::FixedSizeBinary(32));
        assert!(declared.field.metadata().is_empty());
    }

    let (registry, id) = registry::<(
        Vec<u8>,
        [u8; 32],
        Vec<u16>,
        [u16; 3],
        Compact<u64>,
        (),
        [u8; 0],
        [u16; 0],
        Record,
        BTreeMap<u32, u64>,
    )>();
    let meta = metadata::metadata(Arc::new(registry.clone()));
    let runtime = Runtime::read(&meta.1).unwrap();
    let declared = schema::from_registry(registry, id);
    let columns = fields(&declared.field);
    assert_eq!(columns[0].data_type(), &DataType::BinaryView);
    assert_eq!(columns[1].data_type(), &DataType::FixedSizeBinary(32));
    assert!(
        matches!(columns[2].data_type(), DataType::List(item) if item.data_type() == &DataType::UInt16)
    );
    assert!(
        matches!(columns[3].data_type(), DataType::FixedSizeList(item, 3) if item.data_type() == &DataType::UInt16)
    );
    assert_eq!(columns[4].data_type(), &DataType::UInt64);
    assert_eq!(columns[5].data_type(), &DataType::Boolean);
    assert_eq!(columns[6].data_type(), &DataType::BinaryView);
    assert!(
        matches!(columns[7].data_type(), DataType::List(item) if item.data_type() == &DataType::UInt16)
    );
    assert!(columns.iter().all(|column| column.metadata().is_empty()));
    let record = fields(&columns[8]);
    assert_eq!(record[0].name(), "amount");
    assert_eq!(record[0].data_type(), &DataType::Decimal256(39, 0));
    assert!(record[0].metadata().is_empty());
    let root = runtime.tree(id).unwrap();
    let Tree::Record(items) = &root.root else { panic!("tuple") };
    let Tree::Record(members) = items[8].1.body() else { panic!("record") };
    let Tree::Wrapper { path, inner: _ } = &members[0].1 else { panic!("amount") };
    assert_eq!(path.to_string(), "core::schema::Amount");
    assert_eq!(record[1].name(), "optional");
    assert_eq!(record[1].data_type(), &DataType::Boolean);
    assert!(record[1].is_nullable());
    let DataType::List(pair) = columns[9].data_type() else { panic!("map sequence") };
    let pair = fields(pair);
    assert_eq!(pair[0].data_type(), &DataType::UInt32);
    assert_eq!(pair[1].data_type(), &DataType::UInt64);

    let nested = schema::schema::<Option<Option<()>>>();
    assert!(nested.field.is_nullable());
    assert!(nested.field.metadata().is_empty());
    let inner = fields(&nested.field);
    assert_eq!(inner.len(), 2);
    assert_eq!(inner[0].name(), "tag");
    assert_eq!(inner[0].data_type(), &DataType::Utf8View);
    assert_eq!(inner[1].name(), "Some");
    assert_eq!(inner[1].data_type(), &DataType::Boolean);
    assert!(inner[1].is_nullable());
    let optional = schema::schema::<Option<u32>>();
    assert_eq!(optional.field.data_type(), &DataType::UInt32);
    assert!(optional.field.is_nullable());

    let (mut registry, id) = crate::schema::registry::<()>();
    let compact = registry.types.len() as u32;
    let mut ty = registry.types[id as usize].ty.clone();
    ty.type_def = scale_info::TypeDefCompact { type_param: id.into() }.into();
    registry.types.push(PortableType { id: compact, ty });
    let declared = schema::from_registry(registry, compact);
    assert_eq!(declared.field.data_type(), &DataType::Boolean);

    for order in ["Lsb0", "Msb0"] {
        let (mut registry, root) = bits();
        let TypeDef::BitSequence(bits) = &registry.types[root as usize].ty.type_def else {
            panic!("bits")
        };
        let order_id = bits.bit_order_type.id;
        registry.types[order_id as usize].ty.path.segments =
            vec!["bitvec".into(), "order".into(), order.into()];
        let declared = schema::from_registry(registry, root);
        assert!(
            matches!(declared.field.data_type(), DataType::List(item) if item.data_type() == &DataType::Boolean)
        );
    }

    let (mut registry, id) = crate::schema::registry::<Sparse>();
    let declared = schema::from_registry(registry.clone(), id);
    let sparse = enum_fields(&declared.field);
    let names: Vec<_> = sparse.iter().map(|field| field.name().as_str()).collect();
    assert_eq!(names, ["tag", "Optional", "Number"]);
    assert_eq!(sparse[2].data_type(), &DataType::Decimal256(39, 0));

    let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("enum")
    };
    let payload = value.variants[2].fields.clone();
    value.variants = (0..=u8::MAX)
        .rev()
        .map(|tag| scale_info::Variant {
            name: format!("V{tag}"),
            index: tag,
            fields: if tag.is_multiple_of(3) { Vec::new() } else { payload.clone() },
            docs: Vec::new(),
        })
        .collect();
    let declared = schema::from_registry(registry.clone(), id);
    let columns = enum_fields(&declared.field);
    let non_unit: Vec<_> = (0..=u8::MAX).filter(|tag| !tag.is_multiple_of(3)).collect();
    assert_eq!(columns.len(), 1 + non_unit.len());
    for (field, tag) in columns.iter().skip(1).zip(non_unit) {
        assert_eq!(field.name(), &format!("V{tag}"));
        assert_eq!(field.data_type(), &DataType::Decimal256(39, 0));
    }

    let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("enum")
    };
    value.variants.clear();
    let declared = schema::from_registry(registry, id);
    let empty = enum_fields(&declared.field);
    assert_eq!(empty.len(), 1);
    assert_eq!(empty[0].name(), "tag");
    assert_eq!(empty[0].data_type(), &DataType::Utf8View);
    assert!(declared.field.metadata().is_empty());

    for (registry, id) in [
        crate::schema::registry::<Node>(),
        crate::schema::registry::<Branch>(),
        crate::schema::registry::<Left>(),
    ] {
        let declared = schema::from_registry(registry, id);
        assert!(declared.field.is_nullable());
        assert_eq!(declared.field.data_type(), &DataType::BinaryView);
        assert!(declared.field.metadata().is_empty());
    }
}

fn bits() -> (PortableRegistry, u32) {
    let (mut registry, root) = registry::<(u8, ())>();
    let TypeDef::Tuple(tuple) = &registry.types[root as usize].ty.type_def else { panic!("tuple") };
    let store = tuple.fields[0];
    let order = tuple.fields[1];
    registry.types[order.id as usize].ty.path.segments =
        vec!["bitvec".into(), "order".into(), "Lsb0".into()];
    registry.types[root as usize].ty.type_def =
        scale_info::TypeDefBitSequence { bit_store_type: store, bit_order_type: order }.into();
    (registry, root)
}

#[test]
fn schema_errors_are_exact() {
    let v13 = Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V13(frame_metadata::v13::RuntimeMetadataV13 {
            modules: frame_metadata::decode_different::DecodeDifferent::Decoded(Vec::new()),
            extrinsic: frame_metadata::v13::ExtrinsicMetadata {
                version: 4,
                signed_extensions: Vec::new(),
            },
        }),
    ));
    assert!(matches!(Runtime::read(&v13.1), Err(SchemaError::MissingRegistry)));

    let (mut registry, id) = registry::<u8>();
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry.clone())), u32::MAX),
        Err(SchemaError::UnknownType { ty: u32::MAX })
    ));
    registry.types[id as usize].id = 42;
    let indexed = Declared::try_new(metadata::metadata(Arc::new(registry)), id);
    assert_eq!(indexed.unwrap_err(), SchemaError::MisplacedType { ty: 42, position: id as usize });

    let (mut registry, id) = crate::schema::registry::<Record>();
    let TypeDef::Composite(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("composite")
    };
    value.fields[1].name = value.fields[0].name.clone();
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry)), id),
        Err(SchemaError::DuplicateField { index: 1, ty: _ })
    ));

    let (mut registry, id) = crate::schema::registry::<Sparse>();
    let original = registry.types[id as usize].ty.clone();
    for duplicate_name in [true, false] {
        registry.types[id as usize].ty = original.clone();
        let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
            panic!("enum")
        };
        if duplicate_name {
            value.variants[1].name = value.variants[0].name.clone();
        } else {
            value.variants[1].index = value.variants[0].index;
        }
        assert!(
            matches!(Declared::try_new(metadata::metadata(Arc::new(registry.clone())), id), Err(SchemaError::DuplicateVariant { ty, index: _ }) if ty == id)
        );
    }

    let (mut registry, id) = crate::schema::registry::<Option<u8>>();
    let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("option")
    };
    value.variants[0].name = "Nothing".into();
    assert!(
        matches!(Declared::try_new(metadata::metadata(Arc::new(registry)), id), Err(SchemaError::InvalidOption { ty }) if ty == id)
    );

    let (mut registry, id) = crate::schema::registry::<Compact<u64>>();
    let TypeDef::Compact(value) = &registry.types[id as usize].ty.type_def else {
        panic!("compact")
    };
    let target = value.type_param.id;
    registry.types[target as usize].ty.type_def = TypeDefPrimitive::Bool.into();
    let bool_meta = metadata::metadata(Arc::new(registry.clone()));
    let bool_wire = Runtime::read(&bool_meta.1).unwrap().tree(id).unwrap();
    assert!(matches!(
        shukuzo_core::schema::alignment::Declaration::bound(
            "value",
            &(&bool_wire).into(),
            &mut Charge::default(),
        ),
        Err(AlignmentError::Incompatible)
    ));
    registry.types[id as usize].ty.type_def =
        scale_info::TypeDefCompact { type_param: id.into() }.into();
    let self_meta = metadata::metadata(Arc::new(registry));
    let self_wire = Runtime::read(&self_meta.1).unwrap().tree(id).unwrap();
    assert!(matches!(
        shukuzo_core::schema::alignment::Declaration::bound(
            "value",
            &(&self_wire).into(),
            &mut Charge::default(),
        ),
        Err(AlignmentError::Incompatible)
    ));

    let (mut registry, id) = crate::schema::registry::<[u16; 3]>();
    let TypeDef::Array(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("array")
    };
    value.len = u32::MAX;
    assert!(
        matches!(Declared::try_new(metadata::metadata(Arc::new(registry)), id), Err(SchemaError::ArrayTooLong { ty }) if ty == id)
    );

    let (mut registry, id) = bits();
    let TypeDef::BitSequence(value) = &registry.types[id as usize].ty.type_def else {
        panic!("bits")
    };
    let order = value.bit_order_type.id;
    registry.types[order as usize].ty.path.segments.clear();
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry.clone())), id),
        Err(SchemaError::InvalidBitSequence { ty, source: _ }) if ty == id
    ));
    registry.types[order as usize].ty.path.segments = vec!["OtherOrder".into()];
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry.clone())), id),
        Err(SchemaError::InvalidBitSequence {
            ty,
            source: scale_type_resolver::portable_registry::Error::UnsupportedBitOrderFormatEncountered,
        }) if ty == id
    ));
    registry.types[order as usize].ty.path.segments = vec!["Lsb0".into()];
    let TypeDef::BitSequence(value) = &registry.types[id as usize].ty.type_def else {
        panic!("bits")
    };
    let store = value.bit_store_type.id;
    registry.types[store as usize].ty.type_def = TypeDefPrimitive::U128.into();
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry.clone())), id),
        Err(SchemaError::InvalidBitSequence {
            ty,
            source: scale_type_resolver::portable_registry::Error::UnsupportedBitStoreFormatEncountered,
        }) if ty == id
    ));
    registry.types[id as usize].ty.type_def = scale_info::TypeDefBitSequence {
        bit_store_type: u32::MAX.into(),
        bit_order_type: order.into(),
    }
    .into();
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry)), id),
        Err(SchemaError::InvalidBitSequence {
            ty,
            source: scale_type_resolver::portable_registry::Error::StoreFormatNotFound(u32::MAX),
        }) if ty == id
    ));
}

#[test]
fn schema_graph_ignores_phantoms_and_bounds_nesting() {
    let (mut registry, id) = registry::<(u8, Node)>();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let scalar = tuple.fields[0].id;
    registry.types[scalar as usize].ty.type_params =
        vec![scale_info::TypeParameter { name: "Phantom".into(), ty: Some(id.into()) }];

    let declared = schema::from_registry(registry.clone(), scalar);
    assert_eq!(declared.field.data_type(), &DataType::UInt8);
    registry.types[id as usize].ty.type_def =
        scale_info::TypeDefSequence { type_param: u32::MAX.into() }.into();
    assert_matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry.clone())), scalar),
        Ok(_)
    );
    assert!(matches!(
        Declared::try_new(metadata::metadata(Arc::new(registry)), id),
        Err(SchemaError::UnknownType { ty: u32::MAX })
    ));
}

#[test]
fn schema_depth_limit_counts_root() {
    let (registry, scalar) = registry::<u8>();
    let scalar_type = registry.types[scalar as usize].ty.clone();
    #[expect(
        clippy::disallowed_methods,
        reason = "the test owns a thread whose small stack makes unbounded recursion overflow."
    )]
    std::thread::Builder::new()
        .stack_size(512 << 10)
        .spawn(move || {
            let mut registry =
                PortableRegistry { types: vec![PortableType { id: 0, ty: scalar_type }] };
            for id in 1..=64 {
                let mut ty = registry.types[0].ty.clone();
                ty.type_def = scale_info::TypeDefTuple { fields: vec![(id - 1).into()] }.into();
                registry.types.push(PortableType { id, ty });
            }
            let _ = Declared::try_new(metadata::metadata(Arc::new(registry.clone())), 63).unwrap();
            assert!(matches!(
                Declared::try_new(metadata::metadata(Arc::new(registry.clone())), 64),
                Err(SchemaError::NestingTooDeep { ty: 0 })
            ));
            for id in 1..=64 {
                registry.types[id as usize].ty.type_def =
                    scale_info::TypeDefCompact { type_param: (id - 1).into() }.into();
            }
            assert!(matches!(
                Declared::try_new(metadata::metadata(Arc::new(registry)), 64),
                Err(SchemaError::NestingTooDeep { ty: 0 })
            ));
        })
        .unwrap()
        .join()
        .unwrap();
}

#[derive(Encode, TypeInfo)]
struct Nested(Vec<Vec<u8>>);

#[derive(Encode, TypeInfo)]
struct Recursive(Vec<Self>);

#[test]
fn storage_values_keep_whole_sequences() {
    for (registry, root, expected) in [
        {
            let (registry, root) = registry::<Vec<u8>>();
            (registry, root, Some(DataType::BinaryView))
        },
        {
            let (registry, root) = registry::<Nested>();
            (registry, root, None)
        },
        {
            let (registry, root) = registry::<[u8; 4]>();
            (registry, root, Some(DataType::FixedSizeBinary(4)))
        },
        {
            let (registry, root) = registry::<Option<Vec<u8>>>();
            (registry, root, Some(DataType::BinaryView))
        },
    ] {
        let declared = schema::from_registry(registry, root);
        let actual = declared.field.data_type();
        if let Some(expected) = expected {
            assert_eq!(actual, &expected);
        } else {
            let DataType::List(element) = actual else { panic!("nested byte lists") };
            assert_eq!(element.data_type(), &DataType::BinaryView);
        }
    }
    let (registry, root) = registry::<Recursive>();
    let declared = schema::from_registry(registry, root);
    assert_eq!(declared.field.data_type(), &DataType::BinaryView);
    let value = Recursive(vec![Recursive(Vec::new())]).encode();
    let mut cursor = value.as_slice();
    let _ = decode::column(&declared, &mut cursor).unwrap();
    assert_eq!(cursor, b"");
    assert_eq!(Nested(Vec::new()).encode(), vec![0]);
}

#[test]
fn arrow_views_keep_nested_field_declarations() {
    crate::view_cases::cases(|count, depth, shape, source, expected| {
        assert_eq!(
            &shukuzo_core::schema::view(source),
            expected,
            "{count} {shape} fields at depth {depth}",
        );
        assert_eq!(
            &crate::view_cases::construct(expected),
            expected,
            "{count} {shape} Arrow fields at depth {depth}",
        );
    });
}
