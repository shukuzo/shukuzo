use scale_info::form::PortableForm;
use scale_info::{PortableRegistry, Type, TypeDef, TypeDefPrimitive};

use crate::StoreError;

/// Number of values of a `u8` variant index.
const OUTER_VARIANTS: usize = 256;

fn resolve(types: &PortableRegistry, id: u32) -> Result<&Type<PortableForm>, StoreError> {
    let Some(ty) = types.resolve(id) else { return Err(StoreError::UnknownType { id }) };
    Ok(ty)
}

impl super::Storage {
    /// The phase, event and topics ids when readers can locate the event after its phase.
    pub fn event_layout(&self) -> Result<[u32; 3], StoreError> {
        let types = self.types();
        let registry = types.registry();
        let Some((root, _)) = types.columns().first() else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let Some(TypeDef::Sequence(items)) = registry.resolve(*root).map(|item| &item.type_def)
        else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let Some(TypeDef::Composite(record)) =
            registry.resolve(items.type_param.id).map(|item| &item.type_def)
        else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let [phase, event, topics] = record.fields.as_slice() else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let [_, Some(outer)] = types.outer() else { return Err(StoreError::UnsupportedEventShape) };
        if event.ty.id != outer {
            return Err(StoreError::UnsupportedEventShape);
        }
        let Some(TypeDef::Variant(phases)) = registry.resolve(phase.ty.id).map(|ty| &ty.type_def)
        else {
            return Err(StoreError::UnsupportedEventShape);
        };
        for arm in &phases.variants {
            match (arm.index, arm.fields.as_slice()) {
                (0, [index])
                    if matches!(
                        registry.resolve(index.ty.id).map(|ty| &ty.type_def),
                        Some(TypeDef::Primitive(TypeDefPrimitive::U32))
                    ) => {}
                (1.., []) => {}
                _ => return Err(StoreError::UnsupportedEventShape),
            }
        }
        Ok([phase.ty.id, outer, topics.ty.id])
    }
}

/// The outer event variants whose occurrences an index keys, by variant index. A variant that
/// wraps exactly one variant type begins each event with its pallet index and that pallet's event
/// variant index; an occurrence of any other variant has no index row.
pub(crate) fn keyed(
    types: &PortableRegistry,
    event: u32,
) -> Result<[bool; OUTER_VARIANTS], StoreError> {
    let TypeDef::Variant(outer) = &resolve(types, event)?.type_def else {
        return Err(StoreError::UnsupportedMetadata);
    };
    let mut keyed = [false; OUTER_VARIANTS];
    for variant in &outer.variants {
        let slot = keyed.get_mut(usize::from(variant.index)).expect("a u8 index is below 256");
        *slot = match variant.fields.as_slice() {
            [field] => matches!(resolve(types, field.ty.id)?.type_def, TypeDef::Variant(_)),
            _ => false,
        };
    }
    Ok(keyed)
}
