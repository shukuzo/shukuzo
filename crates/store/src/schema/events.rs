use shukuzo_core::schema::declaration::{Tree, Wire};

use crate::StoreError;

/// Number of values of a `u8` variant index.
pub(crate) const OUTER_VARIANTS: usize = 256;

/// The direct event members of a variable list's record, in wire order.
pub(crate) fn members(value: &Tree) -> Option<(&Tree, impl Iterator<Item = (usize, &Tree)>)> {
    let Tree::List { length: None, element } = value else { return None };
    let Tree::Record(fields) = element.body() else { return None };
    let direct = fields
        .iter()
        .enumerate()
        .filter(|(_, (_, field))| matches!(field, Tree::OuterEvent))
        .map(|(position, (_, field))| (position, field));
    Some((element, direct))
}

/// The outer event variants whose occurrences an index keys, by variant index. A variant that
/// wraps exactly one variant type begins each event with its pallet index and that pallet's event
/// variant index; an occurrence of any other variant has no index row.
pub(crate) fn keyed(outer: &Wire<Tree>) -> Result<[bool; OUTER_VARIANTS], StoreError> {
    let Some(pallets) = outer.pallets() else { return Err(StoreError::UnsupportedMetadata) };
    let mut keyed = [false; OUTER_VARIANTS];
    for pallet in pallets.choices() {
        let slot = keyed.get_mut(usize::from(pallet.index())).expect("a u8 index is below 256");
        *slot = outer.wrapped(&pallet).is_some();
    }
    Ok(keyed)
}
