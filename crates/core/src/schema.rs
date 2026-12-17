//! Portable type declarations and alignment from runtime metadata.

use core::{error, fmt};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use frame_metadata::RuntimeMetadata;
use scale_info::form::PortableForm;
use scale_info::{PortableRegistry, Type, TypeDef, TypeDefPrimitive};
use scale_type_resolver::portable_registry;
use shukuzo_kernel::limits::Depth;

use crate::decode;
use crate::error::ErrorKind;

pub mod alignment;
pub mod declaration;

/// Reasons runtime metadata gives no schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaError {
    /// A portable array is longer than an Arrow list addresses.
    ArrayTooLong {
        /// The portable array type.
        ty: u32,
    },
    /// Two fields of a portable type share a name.
    DuplicateField {
        /// The portable type.
        ty: u32,
        /// Position of the second field among the type's fields.
        index: usize,
    },
    /// Two variants of a portable enum share a name or an index.
    DuplicateVariant {
        /// The portable enum type.
        ty: u32,
        /// Index byte of the second variant.
        index: u8,
    },
    /// A bit sequence names store or order types the decoder does not read; the inner error
    /// says which.
    InvalidBitSequence {
        /// The bit sequence type.
        ty: u32,
        /// What the registry declares wrongly.
        source: portable_registry::Error,
    },
    /// A type named `Option` differs from the `None`/`Some` encoding.
    InvalidOption {
        /// The portable `Option` type.
        ty: u32,
    },
    /// An entry is not at its declared position in the registry.
    MisplacedType {
        /// Declared type id.
        ty: u32,
        /// Position of this entry.
        position: usize,
    },
    /// The metadata version has no portable registry.
    MissingRegistry,
    /// An Arrow field would nest deeper than `MAX_DEPTH`.
    NestingTooDeep {
        /// The portable type met beyond the bound.
        ty: u32,
    },
    /// A portable type is absent from the registry.
    UnknownType {
        /// The absent type id.
        ty: u32,
    },
}

impl SchemaError {
    /// The class a caller acts on.
    pub const fn kind(&self) -> ErrorKind {
        match self {
            Self::ArrayTooLong { ty: _ } | Self::NestingTooDeep { ty: _ } => ErrorKind::Exhausted,
            Self::DuplicateField { ty: _, index: _ }
            | Self::DuplicateVariant { ty: _, index: _ }
            | Self::InvalidBitSequence { ty: _, source: _ }
            | Self::InvalidOption { ty: _ }
            | Self::MisplacedType { ty: _, position: _ }
            | Self::MissingRegistry
            | Self::UnknownType { ty: _ } => ErrorKind::Source,
        }
    }
}

impl fmt::Display for SchemaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ArrayTooLong { ty } => {
                write!(f, "portable array {ty} is longer than Arrow's i32 length")
            }
            Self::DuplicateField { ty, index } => {
                write!(f, "field {index} of portable type {ty} repeats a field name")
            }
            Self::DuplicateVariant { ty, index } => {
                write!(f, "portable enum {ty} has a duplicate variant name or index {index}")
            }
            Self::InvalidBitSequence { ty, source: _ } => {
                write!(f, "bit sequence {ty} has store or order types that are not read")
            }
            Self::InvalidOption { ty } => {
                write!(f, "portable Option {ty} differs from the declared None/Some encoding")
            }
            Self::MisplacedType { ty, position } => {
                write!(f, "portable type {ty} is at position {position} in the registry")
            }
            Self::MissingRegistry => f.write_str("metadata has no portable registry"),
            Self::NestingTooDeep { ty } => write!(
                f,
                "Arrow field for portable type {ty} exceeds the accepted nesting depth of {}",
                crate::scale::MAX_DEPTH
            ),
            Self::UnknownType { ty } => write!(f, "portable type {ty} is absent"),
        }
    }
}

impl error::Error for SchemaError {}

/// Preserve the declared field while requesting native Arrow view values.
pub fn view(field: &Field) -> Field {
    viewed(field, decode::ARROW)
}

fn viewed(field: &Field, depth: Depth) -> Field {
    let below = depth.descend().expect("a schema's column nests within the walk budget");
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    let data_type = match field.data_type() {
        DataType::Binary => DataType::BinaryView,
        DataType::Utf8 => DataType::Utf8View,
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().map(|child| Arc::new(viewed(child, below))).collect())
        }
        DataType::List(field) => DataType::List(Arc::new(viewed(field, below))),
        DataType::FixedSizeList(field, length) => {
            DataType::FixedSizeList(Arc::new(viewed(field, below)), *length)
        }
        data_type => data_type.clone(),
    };
    field.clone().with_data_type(data_type)
}

/// The portable registry of V14 to V16 metadata.
pub fn registry(metadata: &RuntimeMetadata) -> Option<&PortableRegistry> {
    #[expect(clippy::wildcard_enum_match_arm, reason = "this match consumes an upstream enum")]
    match metadata {
        RuntimeMetadata::V14(metadata) => Some(&metadata.types),
        RuntimeMetadata::V15(metadata) => Some(&metadata.types),
        RuntimeMetadata::V16(metadata) => Some(&metadata.types),
        _ => None,
    }
}

/// Which of the two outer enums of the metadata a lookup reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OuterEnum {
    /// The call enum.
    Call,
    /// The event enum.
    Event,
}

impl OuterEnum {
    /// Selects the entry for this outer enum from a `[call, event]` pair.
    pub fn slot<T>(self, pair: [T; 2]) -> T {
        let [call, event] = pair;
        match self {
            Self::Call => call,
            Self::Event => event,
        }
    }
}

/// Where a declared field stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Place {
    /// A member of a struct, a variant or a list.
    Member,
    /// A root of the declaration.
    Root,
}

/// The error of a portable type id that the registry does not declare.
const fn absent(id: u32) -> SchemaError {
    SchemaError::UnknownType { ty: id }
}

/// Whether `ty` is a variant type wrapping each of the `(index, name, event type)` pallets.
fn wraps_events(ty: &Type<PortableForm>, events: &[(u8, &str, u32)]) -> bool {
    match &ty.type_def {
        TypeDef::Variant(value) => {
            !events.is_empty()
                && value.variants.len() == events.len()
                && value.variants.iter().all(|variant| {
                    events.iter().any(|&(index, name, event)| {
                        variant.index == index
                            && variant.name == name
                            && matches!(
                                &variant.fields[..],
                                [field] if field.name.is_none() && field.ty.id == event
                            )
                    })
                })
        }
        TypeDef::Composite(_)
        | TypeDef::Sequence(_)
        | TypeDef::Array(_)
        | TypeDef::Tuple(_)
        | TypeDef::Primitive(_)
        | TypeDef::Compact(_)
        | TypeDef::BitSequence(_) => false,
    }
}

fn targets(ty: &Type<PortableForm>, children: &mut Vec<u32>) {
    children.clear();
    match &ty.type_def {
        TypeDef::Composite(value) => children.extend(value.fields.iter().map(|field| field.ty.id)),
        TypeDef::Variant(value) => children.extend(
            value
                .variants
                .iter()
                .flat_map(|variant| variant.fields.iter().map(|field| field.ty.id)),
        ),
        TypeDef::Tuple(value) => children.extend(value.fields.iter().map(|field| field.id)),
        TypeDef::Sequence(value) => children.push(value.type_param.id),
        TypeDef::Array(value) => children.push(value.type_param.id),
        TypeDef::Compact(value) => children.push(value.type_param.id),
        // Bit store/order and phantom parameters are not encoded child values.
        TypeDef::Primitive(_) | TypeDef::BitSequence(_) => {}
    }
}

fn option(id: u32, value: &scale_info::TypeDefVariant<PortableForm>) -> Result<u32, SchemaError> {
    let none = value
        .variants
        .iter()
        .any(|variant| variant.index == 0 && variant.name == "None" && variant.fields.is_empty());
    let some = value
        .variants
        .iter()
        .filter_map(|variant| match &variant.fields[..] {
            [field] if variant.index == 1 && variant.name == "Some" && field.name.is_none() => {
                Some(field.ty.id)
            }
            _ => None,
        })
        .next();
    match (value.variants.len(), none, some) {
        (2, true, Some(some)) => Ok(some),
        _ => Err(SchemaError::InvalidOption { ty: id }),
    }
}

/// Whether the type `item` is `u8`.
fn is_bytes(registry: &PortableRegistry, item: u32) -> Result<bool, SchemaError> {
    let Some(ty) = registry.resolve(item) else { return Err(absent(item)) };
    Ok(matches!(ty.type_def, TypeDef::Primitive(TypeDefPrimitive::U8)))
}

/// The nesting a column may take below its level, counting itself.
const COLUMN: Depth = Depth(crate::scale::MAX_DEPTH);

/// `depth` one level deeper, where `id`'s field takes that level.
fn deeper(id: u32, depth: Depth) -> Result<Depth, SchemaError> {
    depth.descend().ok_or(SchemaError::NestingTooDeep { ty: id })
}

/// A portable type id as a position in the registry.
fn as_index(id: u32) -> usize {
    usize::try_from(id).expect("a portable type id fits usize")
}

#[cfg(test)]
pub(crate) mod tests;
