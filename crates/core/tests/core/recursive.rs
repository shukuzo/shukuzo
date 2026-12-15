//! A type that belongs to a recursive group is its SCALE bytes (`BinaryView`) wherever it is
//! referenced. Everything outside the group is typed as before.
use std::sync::Arc;

use arrow::array::{Array as _, AsArray as _};
use arrow::datatypes::DataType;
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode;
use scale_info::TypeInfo;

use crate::support::schema::Declared;

#[derive(Encode, TypeInfo)]
pub struct Tree {
    pub value: u16,
    pub next: Option<Box<Self>>,
}

#[derive(Encode, TypeInfo)]
pub struct Forest {
    pub count: u32,
    pub first: Tree,
    pub rest: Vec<Tree>,
    pub maybe: Option<Tree>,
}

fn leaf(value: u16) -> Tree {
    Tree { value, next: None }
}

fn chain(depth: u16) -> Tree {
    (1..depth).fold(leaf(0), |tree, value| Tree { value, next: Some(Box::new(tree)) })
}

#[test]
fn recursive_values_are_their_bytes() {
    let pallet = v14::PalletMetadata {
        name: "Types",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Types",
            entries: vec![v14::StorageEntryMetadata {
                name: "Nodes",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Twox64Concat],
                    key: scale_info::meta_type::<u32>(),
                    value: scale_info::meta_type::<Forest>(),
                },
                default: Vec::new(),
                docs: Vec::new(),
            }],
        }),
        calls: None,
        event: None,
        constants: Vec::new(),
        error: None,
        index: 8,
    };
    let metadata = v14::RuntimeMetadataV14::new(
        vec![pallet],
        v14::ExtrinsicMetadata {
            ty: scale_info::meta_type::<()>(),
            version: 4,
            signed_extensions: Vec::new(),
        },
        scale_info::meta_type::<()>(),
    );
    let metadata = Arc::new(RuntimeMetadataPrefixed::from(metadata));
    let RuntimeMetadata::V14(declared) = &metadata.1 else { unreachable!("V14 metadata") };
    let info = declared.storage_info("Types", "Nodes").unwrap();
    let key = Declared::try_new(Arc::clone(&metadata), info.keys[0].key_id).unwrap();
    let value = Declared::try_new(Arc::clone(&metadata), info.value_id).unwrap();
    assert_eq!(key.field.data_type(), &DataType::UInt32);
    let DataType::Struct(members) = value.field.data_type() else { panic!("forest struct") };
    let names: Vec<_> = members.iter().map(|field| field.name()).collect();
    assert_eq!(names, ["count", "first", "rest", "maybe"]);
    assert_eq!(members[0].data_type(), &DataType::UInt32);
    assert_eq!(members[1].data_type(), &DataType::BinaryView);
    let DataType::List(item) = members[2].data_type() else { panic!("a list of trees") };
    assert_eq!(item.data_type(), &DataType::BinaryView);
    assert_eq!(members[3].data_type(), &DataType::BinaryView);
    assert!(members[3].is_nullable());

    let forests = [
        Forest {
            count: 3,
            first: Tree { value: 201, ..chain(200) },
            rest: vec![leaf(4), chain(3), Tree { value: 202, ..chain(200) }],
            maybe: Some(Tree { value: 203, ..chain(200) }),
        },
        Forest { count: 0, first: leaf(6), rest: Vec::new(), maybe: None },
    ];
    let encoded = forests.each_ref().map(Encode::encode);
    let program = value.program();
    let decoded =
        crate::support::decode::rows(&program, &encoded.each_ref().map(Vec::as_slice)).unwrap();
    let rows = decoded.value().as_struct();
    let rest = rows.column(2).as_list::<i32>();
    for (row, forest) in forests.iter().enumerate() {
        assert_eq!(
            rows.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(row),
            forest.count
        );
        assert_eq!(rows.column(1).as_binary_view().value(row), forest.first.encode());
        let items = rest.value(row);
        assert_eq!(items.len(), forest.rest.len());
        for (index, tree) in forest.rest.iter().enumerate() {
            assert_eq!(items.as_binary_view().value(index), tree.encode());
        }
        let maybe = rows.column(3).as_binary_view();
        match &forest.maybe {
            Some(tree) => {
                assert!(maybe.is_valid(row));
                assert_eq!(maybe.value(row), tree.encode());
            }
            None => assert!(maybe.is_null(row)),
        }
        assert_eq!(value.encode(decoded.value().as_ref(), row).unwrap(), Some(forest.encode()));
    }
}
