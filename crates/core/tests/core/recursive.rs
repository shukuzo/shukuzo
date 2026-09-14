//! A type that belongs to a recursive group is an opaque value wherever it is referenced: the
//! value's SCALE bytes and the identity of the metadata they decode under. Everything outside the
//! group is typed as before.
use arrow::array::{Array, ArrayRef, AsArray as _, BinaryArray, FixedSizeBinaryArray, StructArray};
use arrow::datatypes::DataType;
use frame_decode::storage::StorageTypeInfo as _;
use frame_metadata::{RuntimeMetadata, RuntimeMetadataPrefixed, v14};
use parity_scale_codec::Encode;
use scale_info::{TypeInfo, meta_type};
use shukuzo_core::decode::program::Program;
use shukuzo_core::encode;
use shukuzo_core::encode::EncodeError;
use shukuzo_core::memory::Charge;
use shukuzo_core::schema::Schema;
use std::sync::Arc;

#[derive(Clone, Encode, TypeInfo)]
pub struct Tree {
    pub value: u16,
    pub next: Option<Box<Self>>,
}

#[derive(Clone, Encode, TypeInfo)]
pub struct Forest {
    pub count: u32,
    pub first: Tree,
    pub rest: Vec<Tree>,
    pub maybe: Option<Tree>,
}

const IDENTITY: [u8; 32] = [7; 32];

/// `Types.Nodes`, a map from `u32` to [`Forest`], selected as a storage declaration.
fn nodes() -> Schema {
    let pallet = v14::PalletMetadata {
        name: "Types",
        storage: Some(v14::PalletStorageMetadata {
            prefix: "Types",
            entries: vec![v14::StorageEntryMetadata {
                name: "Nodes",
                modifier: v14::StorageEntryModifier::Optional,
                ty: v14::StorageEntryType::Map {
                    hashers: vec![v14::StorageHasher::Twox64Concat],
                    key: meta_type::<u32>(),
                    value: meta_type::<Forest>(),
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
        v14::ExtrinsicMetadata { ty: meta_type::<()>(), version: 4, signed_extensions: Vec::new() },
        meta_type::<()>(),
    );
    let metadata = Arc::new(RuntimeMetadataPrefixed::from(metadata));
    let RuntimeMetadata::V14(declared) = &metadata.1 else { unreachable!("V14 metadata") };
    let info = declared.storage_info("Types", "Nodes").unwrap();
    Schema::new(Arc::clone(&metadata), &IDENTITY, &[]).unwrap().storage(&info).unwrap().schema
}

fn leaf(value: u16) -> Tree {
    Tree { value, next: None }
}

fn chain(depth: u16) -> Tree {
    (1..depth).fold(leaf(0), |tree, value| Tree { value, next: Some(Box::new(tree)) })
}

/// The value column of `forests`.
fn decoded(schema: &Schema, forests: &[Forest]) -> ArrayRef {
    let program = Program::new(schema, 1).unwrap();
    let mut charge = Charge::default();
    let mut decoder = program.decoder(0, 0, &mut charge).unwrap();
    let encoded: Vec<Vec<u8>> = forests.iter().map(Encode::encode).collect();
    for bytes in &encoded {
        let (next, rest) = decoder.append(bytes, &mut charge).unwrap();
        assert_eq!(rest, [0u8; 0]);
        decoder = next;
    }
    Arc::clone(decoder.finish(&mut charge).unwrap().value())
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

/// The payload of an `Option` member's `Some` variant.
fn some(option: &ArrayRef) -> &ArrayRef {
    let variants = option.as_struct().column_by_name("variants").unwrap();
    variants.as_struct().column_by_name("Some").unwrap().as_struct().column(0)
}

#[test]
fn recursive_values_are_their_bytes_and_metadata_identity() {
    let schema = nodes();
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
            first: Tree { value: 1, next: Some(Box::new(leaf(2))) },
            rest: vec![leaf(4), chain(3)],
            maybe: Some(leaf(5)),
        },
        Forest { count: 0, first: leaf(6), rest: Vec::new(), maybe: None },
    ];
    let decoded = decoded(&schema, &forests);
    let value = decoded.as_struct();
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
        let tag = value.column(3).as_struct().column(0);
        match &forest.maybe {
            Some(tree) => assert_eq!(opaque(some(value.column(3)), row), (tree.encode(), IDENTITY)),
            None => assert_eq!(tag.as_primitive::<arrow::datatypes::UInt8Type>().value(row), 0),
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
        let tampered = replaced(&decoded, "first", replaced(first, member, replacement));
        let error = encode::rows(&schema, 1, tampered.as_ref())
            .and_then(|encode| encode.row(0))
            .unwrap_err();
        assert!(
            matches!(
                (member, &error),
                ("encoded", EncodeError::UnexpectedBytes { count: 1, .. })
                    | ("metadata_identity", EncodeError::IdentityMismatch { .. })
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

#[test]
fn deeply_nested_recursive_values_are_one_opaque_value() {
    let schema = nodes();
    let deep = chain(200);
    let forest = Forest {
        count: 1,
        first: deep.clone(),
        rest: vec![deep.clone()],
        maybe: Some(deep.clone()),
    };
    let value = decoded(&schema, core::slice::from_ref(&forest));
    let value = value.as_struct();
    assert_eq!(opaque(value.column(1), 0), (deep.encode(), IDENTITY));
    assert_eq!(opaque(&value.column(2).as_list::<i32>().value(0), 0), (deep.encode(), IDENTITY));
    assert_eq!(opaque(some(value.column(3)), 0), (deep.encode(), IDENTITY));
}
