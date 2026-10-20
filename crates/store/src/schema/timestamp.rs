use crate::StoreError;
use crate::schema::events::PREFIX_BYTES;
#[cfg(any(test, feature = "testing"))]
use frame_metadata::RuntimeMetadata;
use scale_info::{PortableRegistry, TypeDef, TypeDefPrimitive};

/// The primitive type `metadata` declares for the timestamp storage entry `binding` names,
/// refused unless it is the binding's primitive.
#[cfg(any(test, feature = "testing"))]
pub fn prepare(
    metadata: &RuntimeMetadata,
    binding: &([u8; PREFIX_BYTES], TypeDefPrimitive),
) -> Result<TypeDefPrimitive, StoreError> {
    let Some(declared) = crate::schema::declarations(metadata) else {
        return Err(StoreError::UnsupportedMetadata);
    };
    let Some(types) = shukuzo_core::schema::registry(metadata) else {
        return Err(StoreError::UnsupportedMetadata);
    };
    select(types, declared.entries.iter().map(|(entry, plain)| (entry, *plain)), binding)
}

pub(crate) fn select<'entries>(
    types: &PortableRegistry,
    entries: impl Iterator<Item = (&'entries [u8; PREFIX_BYTES], Option<u32>)>,
    binding: &([u8; PREFIX_BYTES], TypeDefPrimitive),
) -> Result<TypeDefPrimitive, StoreError> {
    let (key, expected) = binding;
    let mut selected = None;
    for (prefix, plain) in entries {
        if prefix != key {
            continue;
        }
        let Some(ty) = plain else { return Err(StoreError::UnsupportedMetadata) };
        let Some(resolved) = types.resolve(ty) else {
            return Err(StoreError::UnknownType { id: ty });
        };
        let TypeDef::Primitive(primitive) = &resolved.type_def else {
            return Err(StoreError::UnsupportedMetadata);
        };
        if primitive != expected || selected.replace(primitive.clone()).is_some() {
            return Err(StoreError::UnsupportedMetadata);
        }
    }
    let Some(selected) = selected else { return Err(StoreError::UnsupportedMetadata) };
    Ok(selected)
}
