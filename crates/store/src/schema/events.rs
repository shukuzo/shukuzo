use crate::StoreError;
use scale_info::form::PortableForm;
use scale_info::{PortableRegistry, Type, TypeDef, TypeDefPrimitive, Variant};
use shukuzo_core::merkle::Entry;

/// Length of a storage prefix, in bytes.
pub(crate) const PREFIX_BYTES: usize = 32;

/// Number of variants of an event phase.
const PHASE_VARIANTS: u8 = 3;

/// Number of values of a `u8` variant index.
const OUTER_VARIANTS: usize = 256;

fn resolve(types: &PortableRegistry, id: u32) -> Result<&Type<PortableForm>, StoreError> {
    let Some(ty) = types.resolve(id) else { return Err(StoreError::UnknownType { id }) };
    Ok(ty)
}

/// Whether the phase variants are one variant of a `u32` and two variants of no fields.
fn shaped(
    types: &PortableRegistry,
    variants: &[Variant<PortableForm>],
) -> Result<bool, StoreError> {
    for index in 0..PHASE_VARIANTS {
        let Some(variant) = variants.iter().find(|variant| variant.index == index) else {
            return Ok(false);
        };
        if index == 0 {
            let [field] = variant.fields.as_slice() else { return Ok(false) };
            if resolve(types, field.ty.id)?.type_def != TypeDef::Primitive(TypeDefPrimitive::U32) {
                return Ok(false);
            }
        } else if !variant.fields.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The plain entry holding `EventRecord`s.
pub(crate) fn entry<'entries>(
    types: &PortableRegistry,
    entries: impl Iterator<Item = (&'entries [u8; PREFIX_BYTES], u32)>,
    outer: Option<u32>,
) -> Result<Option<Entry>, StoreError> {
    let mut selected = None;
    let mut ambiguous = false;
    for (prefix, ty) in entries {
        let TypeDef::Sequence(sequence) = &resolve(types, ty)?.type_def else { continue };
        let TypeDef::Composite(record) = &resolve(types, sequence.type_param.id)?.type_def else {
            continue;
        };
        let [phase, event, topics] = record.fields.as_slice() else { continue };
        if outer.is_some_and(|outer| event.ty.id != outer) {
            continue;
        }
        let TypeDef::Variant(phase) = &resolve(types, phase.ty.id)?.type_def else { continue };
        if phase.variants.len() != usize::from(PHASE_VARIANTS) {
            continue;
        }
        let shape = shaped(types, &phase.variants)?;
        if !matches!(resolve(types, event.ty.id)?.type_def, TypeDef::Variant(_)) {
            continue;
        }
        if !shape || !matches!(resolve(types, topics.ty.id)?.type_def, TypeDef::Sequence(_)) {
            continue;
        }
        if selected.is_some() {
            ambiguous = true;
        }
        selected = Some(Entry::Main(Entry::of(prefix).into_owned()));
    }
    // Two plain entries of `EventRecord` shape leave no event entry: the events stay typed
    // storage, and an index derives no occurrences from either.
    Ok(selected.filter(|_| !ambiguous))
}

/// The outer event variants whose occurrences an index keys, by variant index. A variant that
/// wraps exactly one variant type begins each event with its pallet index and that pallet's event
/// variant index; an occurrence of any other variant has no index row.
pub(crate) fn keyed(
    types: &PortableRegistry,
    records: u32,
) -> Result<[bool; OUTER_VARIANTS], StoreError> {
    // reason: entry selects only a sequence of three-field records whose event type is a variant.
    let TypeDef::Sequence(sequence) = &resolve(types, records)?.type_def else {
        unreachable!("selected event entry")
    };
    let TypeDef::Composite(record) = &resolve(types, sequence.type_param.id)?.type_def else {
        unreachable!("selected event record")
    };
    let [_, event, _] = record.fields.as_slice() else { unreachable!("selected event record") };
    let TypeDef::Variant(outer) = &resolve(types, event.ty.id)?.type_def else {
        unreachable!("selected event type")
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
