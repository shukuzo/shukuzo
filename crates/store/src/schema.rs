use std::sync::Arc;

use arrow::array::AsArray as _;
use arrow::datatypes::{DataType, Field, SchemaRef};
use frame_decode::storage::{
    StorageInfo, StorageInfoError, StorageTypeInfo as _, encode_storage_key_prefix,
};
use frame_metadata::RuntimeMetadata;
use shukuzo_core::decode;
use shukuzo_core::merkle::Entry;
use shukuzo_kernel::limits::Depth;

use crate::StoreError;

pub(crate) mod events;
/// Independently retained Arrow output.
pub mod output;

/// Metadata allocated when Arrow casts ordinary binary/string arrays to views. Payload,
/// validity and list-offset buffers remain shared with the source arrays.
pub fn view_bytes(array: &dyn arrow::array::Array) -> Result<usize, StoreError> {
    viewed_bytes(array, decode::ARROW)
}

fn viewed_bytes(array: &dyn arrow::array::Array, depth: Depth) -> Result<usize, StoreError> {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    #[expect(
        clippy::wildcard_enum_match_arm,
        reason = "other accepted Arrow types keep their buffers"
    )]
    match array.data_type() {
        DataType::Binary | DataType::Utf8 => {
            let Some(bytes) = array.len().checked_mul(size_of::<u128>()) else {
                return Err(StoreError::SizeOverflow);
            };
            Ok(bytes)
        }
        DataType::Struct(_) => {
            let mut bytes: usize = 0;
            for column in array.as_struct().columns() {
                let inner = viewed_bytes(column.as_ref(), below)?;
                let Some(sum) = bytes.checked_add(inner) else {
                    return Err(StoreError::SizeOverflow);
                };
                bytes = sum;
            }
            Ok(bytes)
        }
        DataType::List(_) => viewed_bytes(array.as_list::<i32>().values().as_ref(), below),
        DataType::FixedSizeList(..) => {
            viewed_bytes(array.as_fixed_size_list().values().as_ref(), below)
        }
        _ => Ok(0),
    }
}

/// A storage declaration: its name, entry and native storage information.
#[derive(Debug)]
struct Declared {
    name: String,
    entry: Entry,
    info: Result<StorageInfo<'static, u32>, StorageInfoError<'static>>,
}

const _: () = assert!(
    size_of::<Declared>() <= 1024,
    "a declaration is kept by value in every pallet, so it stays small",
);

/// One pallet's name and storage declarations.
#[derive(Debug)]
pub struct Pallet {
    name: String,
    storage: Vec<Declared>,
}

impl Pallet {
    /// The pallet's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Each storage entry's name, identity and storage information, in declaration order.
    pub fn entries(&self) -> Entries<'_> {
        Entries(self.storage.iter())
    }

    /// The name and identity of the storage entry at `index` in declaration order.
    pub fn entry(&self, index: usize) -> Option<(&str, &Entry)> {
        let declaration = self.storage.get(index)?;
        Some((declaration.name.as_str(), &declaration.entry))
    }
}

/// The storage entries of a [`Pallet`], in declaration order.
#[derive(Debug)]
pub struct Entries<'pallet>(core::slice::Iter<'pallet, Declared>);

impl<'pallet> Iterator for Entries<'pallet> {
    type Item = (
        &'pallet str,
        &'pallet Entry,
        Result<&'pallet StorageInfo<'static, u32>, &'pallet StorageInfoError<'static>>,
    );

    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|declaration| {
            (declaration.name.as_str(), &declaration.entry, declaration.info.as_ref())
        })
    }
}

pub(crate) type Declarations = Vec<Arc<Pallet>>;

/// The pallets `metadata` declares, when its version has portable types.
pub(crate) fn pallets(metadata: &RuntimeMetadata) -> Option<Vec<Arc<Pallet>>> {
    // The three metadata versions are distinct types with no shared trait over their pallets.
    macro_rules! prepare {
        ($metadata:ident) => {{
            let mut pallets = Vec::with_capacity($metadata.pallets.len());
            for pallet in &$metadata.pallets {
                let mut declared = Vec::new();
                if let Some(storage) = &pallet.storage {
                    for raw in &storage.entries {
                        let prefix = encode_storage_key_prefix(&storage.prefix, &raw.name);
                        let info = $metadata
                            .storage_info(&pallet.name, &raw.name)
                            .map(|info| info.into_owned())
                            .map_err(StorageInfoError::into_owned);
                        declared.push(Declared {
                            name: raw.name.clone(),
                            entry: Entry::Main(Entry::of(&prefix).into_owned()),
                            info,
                        });
                    }
                }
                pallets.push(Arc::new(Pallet { name: pallet.name.clone(), storage: declared }));
            }
            pallets
        }};
    }
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => Some(prepare!(metadata)),
        RuntimeMetadata::V15(metadata) => Some(prepare!(metadata)),
        RuntimeMetadata::V16(metadata) => Some(prepare!(metadata)),
        _ => None,
    }
}

/// The fields of raw storage rows: `key`, block, whether hashed, and `value`.
pub fn raw(key: &str, value: &str) -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new(key, DataType::Binary, false),
        Field::new("block", DataType::UInt32, false),
        Field::new("hashed", DataType::Boolean, true),
        Field::new(value, DataType::Binary, true),
    ]))
}

/// Rows scheduled by the fixed decoder, view and queued-output slots, including validity.
///
/// Each wide enum row holds every variant's slots. Workspace and variable payloads remain
/// admitted independently of this `BATCH_BYTES` scheduling allowance.
pub fn batch_rows(fields: &SchemaRef) -> usize {
    const BATCH_ROWS: usize = 1024;
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    fn width(data_type: &DataType, depth: Depth) -> usize {
        let below = depth.descend().expect("a schema's column nests within the walk budget");
        match data_type {
            DataType::Struct(fields) => {
                1 + fields.iter().map(|field| width(field.data_type(), below)).sum::<usize>()
            }
            DataType::FixedSizeList(field, length) => {
                let length = usize::try_from(*length).expect("a list length is not negative");
                1 + length * width(field.data_type(), below)
            }
            DataType::FixedSizeBinary(length) => {
                usize::try_from(*length).expect("a binary length is not negative") + 1
            }
            DataType::List(_) => 5,
            DataType::Binary | DataType::Utf8 | DataType::BinaryView | DataType::Utf8View => 17,
            DataType::Boolean => 1,
            DataType::Null => 0,
            // reason: `core::schema` builds only the types above and fixed-width primitives.
            other => other.primitive_width().expect("a stored column's type is fixed-width") + 1,
        }
    }
    let width: usize =
        fields.fields().iter().map(|field| width(field.data_type(), decode::ARROW)).sum();
    // reason: reserve decoder capacity, view descriptors and the bounded output within BATCH_BYTES.
    (crate::import::BATCH_BYTES / 8 / width.max(1)).clamp(1, BATCH_ROWS)
}

/// The fields of a body file whose value column is `value`, or binary when untyped.
pub(crate) fn bodies(value: Option<&Field>) -> SchemaRef {
    match value {
        Some(field) => extrinsics(field),
        None => extrinsics(&Field::new("value", DataType::Binary, true)),
    }
}

/// The fields of a body file whose value column is `value`.
pub fn extrinsics(value: &Field) -> SchemaRef {
    Arc::new(arrow::datatypes::Schema::new(vec![
        Field::new("index", DataType::UInt32, true),
        Field::new("block", DataType::UInt32, false),
        Field::new("hashed", DataType::Boolean, true),
        value.clone().with_nullable(true),
    ]))
}
