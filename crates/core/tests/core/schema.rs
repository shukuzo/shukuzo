mod catalog;

use core::assert_matches;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed};
use parity_scale_codec::{Compact, Encode};
use scale_info::{PortableRegistry, PortableType, Registry, TypeDef, TypeDefPrimitive, TypeInfo};
use shukuzo_core::schema::declaration::Tree;
use shukuzo_core::schema::{Schema, SchemaError};

use crate::support::decode;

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

fn variants(field: &Field) -> &Fields {
    let columns = fields(field);
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name(), "tag");
    assert_eq!(columns[0].data_type(), &DataType::UInt8);
    assert!(columns[0].is_nullable());
    assert_eq!(columns[1].name(), "variants");
    assert!(columns[1].is_nullable());
    let variants = fields(&columns[1]);
    assert!(variants.iter().all(|field| field.is_nullable()));
    variants
}

/// The bytes and metadata identity of an opaque recursive value.
fn opaque(field: &Field) {
    let columns = fields(field);
    assert_eq!(columns.len(), 2);
    assert_eq!(columns[0].name(), "encoded");
    assert_eq!(columns[0].data_type(), &DataType::Binary);
    assert_eq!(columns[1].name(), "metadata_identity");
    assert_eq!(columns[1].data_type(), &DataType::FixedSizeBinary(32));
    assert!(columns.iter().all(|column| column.is_nullable()));
    assert!(!columns[0].metadata().contains_key("scale_outer"));
    assert!(!columns[0].metadata().contains_key("scale_type"));
    assert!(!columns[0].metadata().contains_key("scale_path"));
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
    let schema = crate::support::schema::from_registry(scalars.clone(), id);
    assert_eq!(schema.registry(), &scalars);
    let columns = fields(&schema.columns()[0].1);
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
        DataType::Utf8,
        DataType::Utf8,
    ];
    for (index, (column, expected)) in columns.iter().zip(expected).enumerate() {
        assert_eq!(column.name(), &format!("_{index}"));
        assert_eq!(column.data_type(), &expected);
        assert!(column.is_nullable());
    }
    assert_eq!(columns[9].metadata()["signed"], "false");
    assert_eq!(columns[10].metadata()["signed"], "true");
    for (primitive, signed) in [(TypeDefPrimitive::U256, "false"), (TypeDefPrimitive::I256, "true")]
    {
        let (mut registry, id) = registry::<u128>();
        registry.types[id as usize].ty.type_def = primitive.into();
        let schema = crate::support::schema::from_registry(registry.clone(), id);
        assert_eq!(schema.columns()[0].1.data_type(), &DataType::FixedSizeBinary(32));
        assert_eq!(schema.columns()[0].1.metadata()["signed"], signed);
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
    let schema = crate::support::schema::from_registry(registry.clone(), id);
    let columns = fields(&schema.columns()[0].1);
    assert_eq!(columns[0].data_type(), &DataType::Binary);
    assert_eq!(columns[1].data_type(), &DataType::FixedSizeBinary(32));
    assert!(
        matches!(columns[2].data_type(), DataType::List(item) if item.data_type() == &DataType::UInt16)
    );
    assert!(
        matches!(columns[3].data_type(), DataType::FixedSizeList(item,3) if item.data_type() == &DataType::UInt16)
    );
    assert_eq!(columns[4].data_type(), &DataType::UInt64);
    assert_eq!(columns[5].data_type(), &DataType::Boolean);
    assert_eq!(columns[5].metadata()["scale_unit"], "true");
    assert_eq!(columns[6].data_type(), &DataType::Binary);
    assert!(
        matches!(columns[7].data_type(), DataType::List(item) if item.data_type()==&DataType::UInt16)
    );
    assert_eq!(columns[6].metadata()["scale_array_length"], "0");
    assert_eq!(columns[7].metadata()["scale_array_length"], "0");
    let record = fields(&columns[8]);
    assert_eq!(record[0].name(), "amount");
    assert_eq!(record[0].data_type(), &DataType::Decimal256(39, 0));
    assert!(!record[0].metadata().contains_key("scale_path"));
    let root = schema.tree(id).unwrap();
    let Tree::Record(items) = &root.root else { panic!("tuple") };
    let Tree::Record(members) = items[8].1.body() else { panic!("record") };
    let Tree::Wrapper { path, .. } = &members[0].1 else { panic!("amount") };
    assert_eq!(path.to_string(), "core::schema::Amount");
    assert_eq!(record[0].metadata()["signed"], "false");
    assert!(record[1].is_nullable());
    let option = variants(&record[1]);
    assert_eq!(option[0].name(), "None");
    assert_eq!(option[0].metadata()["scale_unit"], "true");
    assert_eq!(option[1].name(), "Some");
    assert_eq!(fields(&option[1])[0].data_type(), &DataType::Boolean);
    let DataType::List(pair) = columns[9].data_type() else { panic!("map sequence") };
    let pair = fields(pair);
    assert_eq!(pair[0].data_type(), &DataType::UInt32);
    assert_eq!(pair[1].data_type(), &DataType::UInt64);

    let schema = crate::support::schema::schema::<Option<Option<()>>>();
    let column = &schema.columns()[0].1;
    assert!(column.is_nullable());
    let nested = variants(column);
    assert_eq!(nested[0].name(), "None");
    assert_eq!(nested[0].metadata()["scale_variant_index"], "0");
    assert_eq!(nested[0].metadata()["scale_unit"], "true");
    let some = fields(&nested[1]);
    assert_eq!(some[0].name(), "_0");
    assert_eq!(some[0].data_type(), &DataType::Boolean);
    assert_eq!(some[0].metadata()["scale_unit"], "true");
    assert!(some[0].is_nullable());
    let schema = crate::support::schema::schema::<Option<u32>>();
    assert_eq!(schema.columns()[0].1.data_type(), &DataType::UInt32);
    assert!(schema.columns()[0].1.is_nullable());

    let (mut registry, id) = crate::schema::registry::<()>();
    let compact = registry.types.len() as u32;
    let mut ty = registry.types[id as usize].ty.clone();
    ty.type_def = scale_info::TypeDefCompact { type_param: id.into() }.into();
    registry.types.push(PortableType { id: compact, ty });
    let schema = crate::support::schema::from_registry(registry.clone(), compact);
    assert_eq!(schema.columns()[0].1.metadata()["scale_unit"], "true");

    for order in ["Lsb0", "Msb0"] {
        let (mut registry, root) = bits();
        let TypeDef::BitSequence(bits) = &registry.types[root as usize].ty.type_def else {
            panic!("bits")
        };
        let order_id = bits.bit_order_type.id;
        registry.types[order_id as usize].ty.path.segments =
            vec!["bitvec".into(), "order".into(), order.into()];
        let schema = crate::support::schema::from_registry(registry.clone(), root);
        assert!(
            matches!(schema.columns()[0].1.data_type(), DataType::List(item) if item.data_type()==&DataType::Boolean)
        );
    }

    let (mut registry, id) = crate::schema::registry::<Sparse>();
    let schema = crate::support::schema::from_registry(registry.clone(), id);
    let sparse = variants(&schema.columns()[0].1);
    assert_eq!(
        sparse
            .iter()
            .map(|field| field.metadata()["scale_variant_index"].parse::<u8>().unwrap())
            .collect::<Vec<_>>(),
        [3, 129, 255]
    );
    assert_eq!(sparse[0].name(), "Unit");
    assert_eq!(sparse[2].name(), "Number");
    assert_eq!(fields(&sparse[2])[0].data_type(), &DataType::Decimal256(39, 0));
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
    let schema = crate::support::schema::from_registry(registry.clone(), id);
    let columns = variants(&schema.columns()[0].1);
    assert_eq!(columns.len(), 256);
    for (tag, field) in columns.iter().enumerate() {
        assert_eq!(field.metadata()["scale_variant_index"], tag.to_string());
        assert_eq!(field.name(), &format!("V{tag}"));
        if tag.is_multiple_of(3) {
            assert_eq!(field.metadata()["scale_unit"], "true");
        } else {
            assert_eq!(fields(field)[0].data_type(), &DataType::Decimal256(39, 0));
        }
    }
    let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("enum")
    };
    value.variants.clear();
    let schema = crate::support::schema::from_registry(registry.clone(), id);
    assert_eq!(schema.columns()[0].1.data_type(), &DataType::Null);
    assert_eq!(schema.columns()[0].1.metadata()["scale_uninhabited"], "true");

    for (registry, id) in [
        crate::schema::registry::<Node>(),
        crate::schema::registry::<Branch>(),
        crate::schema::registry::<Left>(),
    ] {
        let schema = crate::support::schema::from_registry(registry, id);
        let field = &schema.columns()[0].1;
        assert!(!field.is_nullable());
        assert_eq!(schema.columns()[0].0, id);
        opaque(field);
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
    let metadata = Arc::new(RuntimeMetadataPrefixed(
        frame_metadata::META_RESERVED,
        RuntimeMetadata::V13(frame_metadata::v13::RuntimeMetadataV13 {
            modules: frame_metadata::decode_different::DecodeDifferent::Decoded(Vec::new()),
            extrinsic: frame_metadata::v13::ExtrinsicMetadata {
                version: 4,
                signed_extensions: Vec::new(),
            },
        }),
    ));
    assert!(matches!(
        Schema::try_new(metadata, &crate::support::schema::IDENTITY, &[]),
        Err(SchemaError::MissingRegistry)
    ));

    let (mut registry, id) = registry::<u8>();
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", u32::MAX)]
        ),
        Err(SchemaError::UnknownType { ty: u32::MAX })
    ));
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", id), ("value", id)]
        ),
        Err(SchemaError::DuplicateColumn { index: 1 })
    ));
    registry.types[id as usize].id = 42;
    let indexed = Schema::try_new(
        crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
        &crate::support::schema::IDENTITY,
        &[("value", id)],
    );
    assert_eq!(indexed.unwrap_err(), SchemaError::MisplacedType { ty: 42, position: id as usize });
    let (registry, _) = crate::schema::registry::<u8>();

    assert_eq!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[]
        )
        .unwrap()
        .columns(),
        []
    );
    let (mut registry, id) = crate::schema::registry::<Record>();
    let TypeDef::Composite(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("composite")
    };
    value.fields[1].name = value.fields[0].name.clone();
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", id)]
        ),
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
            matches!(Schema::try_new(crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,&[("value",id)]), Err(SchemaError::DuplicateVariant { ty, index: _ }) if ty == id)
        );
    }
    let (mut registry, id) = crate::schema::registry::<Option<u8>>();
    let TypeDef::Variant(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("option")
    };
    value.variants[0].name = "Nothing".into();
    assert!(
        matches!(Schema::try_new(crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,&[("value",id)]), Err(SchemaError::InvalidOption { ty }) if ty == id)
    );
    let (mut registry, id) = crate::schema::registry::<Compact<u64>>();
    let TypeDef::Compact(value) = &registry.types[id as usize].ty.type_def else {
        panic!("compact")
    };
    let target = value.type_param.id;
    registry.types[target as usize].ty.type_def = TypeDefPrimitive::Bool.into();
    assert!(
        matches!(Schema::try_new(crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,&[("value",id)]), Err(SchemaError::InvalidCompact { ty }) if ty == id)
    );
    registry.types[id as usize].ty.type_def =
        scale_info::TypeDefCompact { type_param: id.into() }.into();
    assert!(
        matches!(Schema::try_new(crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,&[("value",id)]), Err(SchemaError::InvalidCompact { ty }) if ty == id)
    );
    let (mut registry, id) = crate::schema::registry::<[u16; 3]>();
    let TypeDef::Array(value) = &mut registry.types[id as usize].ty.type_def else {
        panic!("array")
    };
    value.len = u32::MAX;
    assert!(matches!(Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,
            &[("value", id)]
        ), Err(SchemaError::ArrayTooLong { ty }) if ty == id));
    let (mut registry, id) = bits();
    let TypeDef::BitSequence(value) = &registry.types[id as usize].ty.type_def else {
        panic!("bits")
    };
    let order = value.bit_order_type.id;
    registry.types[order as usize].ty.path.segments.clear();
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,
            &[("value", id)]
        ),
        Err(SchemaError::InvalidBitSequence { ty, source: _ }) if ty == id
    ));
    registry.types[order as usize].ty.path.segments = vec!["OtherOrder".into()];
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,
            &[("value", id)]
        ),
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
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,
            &[("value", id)]
        ),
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
    assert!(matches!(Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())), &crate::support::schema::IDENTITY,
            &[("value", id)]
        ), Err(SchemaError::InvalidBitSequence { ty, source: scale_type_resolver::portable_registry::Error::StoreFormatNotFound(u32::MAX) }) if ty == id));
}

#[test]
fn schema_graph_ignores_phantoms_and_bounds_nesting() {
    let (mut registry, id) = registry::<(u8, Node)>();
    let TypeDef::Tuple(tuple) = &registry.types[id as usize].ty.type_def else { panic!("tuple") };
    let scalar = tuple.fields[0].id;
    registry.types[scalar as usize].ty.type_params =
        vec![scale_info::TypeParameter { name: "Phantom".into(), ty: Some(id.into()) }];

    let schema = crate::support::schema::from_registry(registry.clone(), scalar);
    assert_eq!(schema.columns()[0].1.data_type(), &DataType::UInt8);
    registry.types[id as usize].ty.type_def =
        scale_info::TypeDefSequence { type_param: u32::MAX.into() }.into();
    assert_matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", scalar)]
        ),
        Ok(_)
    );
    assert!(matches!(
        Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
            &crate::support::schema::IDENTITY,
            &[("value", id)]
        ),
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
            let _ = Schema::try_new(
                crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
                &crate::support::schema::IDENTITY,
                &[("value", 63)],
            )
            .unwrap();
            assert!(matches!(
                Schema::try_new(
                    crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
                    &crate::support::schema::IDENTITY,
                    &[("value", 64)]
                ),
                Err(SchemaError::NestingTooDeep { ty: 0 })
            ));
            for id in 1..=64 {
                registry.types[id as usize].ty.type_def =
                    scale_info::TypeDefCompact { type_param: (id - 1).into() }.into();
            }
            assert!(matches!(
                Schema::try_new(
                    crate::support::schema::metadata::metadata(Arc::new(registry.clone())),
                    &crate::support::schema::IDENTITY,
                    &[("value", 64)]
                ),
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
            (registry, root, Some(DataType::Binary))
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
            (registry, root, Some(DataType::Binary))
        },
    ] {
        let shukuzo_core::schema::SelectedStorage { schema, hashers } = Schema::try_new(
            crate::support::schema::metadata::metadata(Arc::new(registry)),
            &crate::support::schema::IDENTITY,
            &[],
        )
        .unwrap()
        .storage(&frame_decode::storage::StorageInfo {
            keys: Vec::new().into(),
            value_id: root,
            default_value: None,
            use_old_v9_storage_hashers: false,
        })
        .unwrap();
        assert_eq!(hashers, []);
        let actual = schema.columns()[0].1.data_type();
        if let Some(expected) = expected {
            assert_eq!(actual, &expected);
        } else {
            let DataType::List(element) = actual else { panic!("nested byte lists") };
            assert_eq!(element.data_type(), &DataType::Binary);
        }
    }
    let (registry, root) = registry::<Recursive>();
    let owner = Schema::try_new(
        crate::support::schema::metadata::metadata(Arc::new(registry)),
        &crate::support::schema::IDENTITY,
        &[],
    )
    .unwrap();
    let shukuzo_core::schema::SelectedStorage { schema, hashers: _ } = owner
        .storage(&frame_decode::storage::StorageInfo {
            keys: Vec::new().into(),
            value_id: root,
            default_value: None,
            use_old_v9_storage_hashers: false,
        })
        .unwrap();
    assert_eq!(schema.columns()[0].0, root);
    opaque(&schema.columns()[0].1);
    let value = Recursive(vec![Recursive(Vec::new())]).encode();
    let mut cursor = value.as_slice();
    let _ = decode::column(&schema, 0, &mut cursor).unwrap();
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
