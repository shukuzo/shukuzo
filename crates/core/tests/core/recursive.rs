//! A type that belongs to a recursive group is an opaque value wherever it is referenced: the
//! value's SCALE bytes and the identity of the metadata they decode under. Everything outside the
//! group is typed as before.
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray, StructArray};
use arrow::datatypes::DataType;
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode::{self, EncodeError};
use shukuzo_core::schema::Schema;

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

const IDENTITY: [u8; 32] = [7; 32];

fn leaf(value: u16) -> Tree {
    Tree { value, next: None }
}

fn chain(depth: u16) -> Tree {
    (1..depth).fold(leaf(0), |tree, value| Tree { value, next: Some(Box::new(tree)) })
}

/// The bytes and metadata identity of the opaque value at `row`.
fn opaque(value: &dyn Array, row: usize) -> (Vec<u8>, [u8; 32]) {
    let value = value.as_struct();
    let names: Vec<_> = value.fields().iter().map(|field| field.name()).collect();
    assert_eq!(names, ["encoded", "metadata_identity"]);
    (
        value.column(0).as_binary::<i32>().value(row).to_vec(),
        value.column(1).as_fixed_size_binary().value(row).try_into().unwrap(),
    )
}

#[test]
fn recursive_values_are_their_bytes_and_metadata_identity() {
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
    let schema = Schema::try_new(Arc::clone(&metadata), &IDENTITY, &[])
        .unwrap()
        .storage(&info)
        .unwrap()
        .schema;
    let [(_, key), (_, value)] = schema.columns() else { panic!("one key and a value") };
    assert_eq!(key.data_type(), &DataType::UInt32);
    let DataType::Struct(members) = value.data_type() else { panic!("forest struct") };
    let names: Vec<_> = members.iter().map(|field| field.name()).collect();
    assert_eq!(names, ["count", "first", "rest", "maybe"]);
    assert_eq!(members[0].data_type(), &DataType::UInt32);
    let DataType::List(item) = members[2].data_type() else { panic!("a list of trees") };
    assert_eq!(item.data_type(), members[1].data_type());
    let DataType::Struct(option) = members[3].data_type() else { panic!("an option of a tree") };
    let names: Vec<_> = option.iter().map(|field| field.name()).collect();
    assert_eq!(names, ["tag", "variants"]);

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
    let program = Program::try_new(&schema, 1).unwrap();
    let decoded =
        crate::support::decode::rows(&program, &encoded.each_ref().map(Vec::as_slice)).unwrap();
    let value = decoded.value().as_struct();
    let rest = value.column(2).as_list::<i32>();
    for (row, forest) in forests.iter().enumerate() {
        assert_eq!(
            value.column(0).as_primitive::<arrow::datatypes::UInt32Type>().value(row),
            forest.count
        );
        assert_eq!(opaque(value.column(1), row), (forest.first.encode(), IDENTITY));
        let items = rest.value(row);
        assert_eq!(items.len(), forest.rest.len());
        for (index, tree) in forest.rest.iter().enumerate() {
            assert_eq!(opaque(&items, index), (tree.encode(), IDENTITY));
        }
        let maybe = value.column(3).as_struct();
        match &forest.maybe {
            Some(tree) => {
                let variants = maybe.column_by_name("variants").unwrap().as_struct();
                let some = variants.column_by_name("Some").unwrap().as_struct().column(0);
                assert_eq!(opaque(some, row), (tree.encode(), IDENTITY));
            }
            None => assert_eq!(
                maybe.column(0).as_primitive::<arrow::datatypes::UInt8Type>().value(row),
                0
            ),
        }
    }
    let native =
        arrow::compute::cast(value, shukuzo_core::schema::view(&schema.columns()[1].1).data_type())
            .unwrap();
    let encoder = encode::rows(&schema, 1, native.as_ref()).unwrap();
    for (row, forest) in forests.iter().enumerate() {
        assert_eq!(encoder.row(row).unwrap(), forest.encode());
    }

    // Bytes that are more than one value, or a value under other metadata, are refused.
    let first = value.column(1);
    let longer: ArrayRef = Arc::new(BinaryArray::from_iter_values(
        forests.iter().map(|forest| [forest.first.encode(), vec![0]].concat()),
    ));
    let other: ArrayRef =
        Arc::new(FixedSizeBinaryArray::try_from_iter(forests.iter().map(|_| [8_u8; 32])).unwrap());
    for (member, replacement) in [("encoded", longer), ("metadata_identity", other)] {
        let tampered = replaced(decoded.value(), "first", replaced(first, member, replacement));
        let error = encode::rows(&schema, 1, tampered.as_ref())
            .and_then(|encode| encode.row(0))
            .unwrap_err();
        assert!(
            matches!(
                (member, &error),
                ("encoded", EncodeError::UnexpectedBytes { count: 1, ty: _ })
                    | ("metadata_identity", EncodeError::IdentityMismatch { ty: _ })
            ),
            "{member}: {error}"
        );
    }
}

/// `array` with its member `name` replaced.
fn replaced(array: &ArrayRef, name: &str, replacement: ArrayRef) -> ArrayRef {
    let (fields, mut columns, nulls) = array.as_struct().clone().into_parts();
    let index = fields.iter().position(|field| field.name() == name).unwrap();
    columns[index] = replacement;
    Arc::new(StructArray::new(fields, columns, nulls))
}
