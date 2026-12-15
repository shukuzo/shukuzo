use shukuzo_core::decode::program::Binding;
use shukuzo_core::schema::declaration::{Tree, Wire};

use crate::StoreError;
use crate::code::declared::{Definition, Resolved};

/// Number of values of a `u8` variant index.
const OUTER_VARIANTS: usize = 256;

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

impl Resolved {
    /// The event source's record, its unique direct event member, and that member's field index.
    pub fn event_record(&self) -> Result<(Binding<'_>, &Tree, usize), StoreError> {
        let Definition::Storage { entry, prefix: _ } = self.definition.as_ref() else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let (tree, mut direct) =
            members(&entry.root.value).ok_or(StoreError::UnsupportedEventShape)?;
        let (Some((position, event)), None) = (direct.next(), direct.next()) else {
            return Err(StoreError::UnsupportedEventShape);
        };
        Ok((self.bind(tree, &entry.definitions)?, event, position))
    }

    /// Which outer event pallet indices wrap a pallet event enum.
    pub fn event_keyed(&self) -> Result<[bool; OUTER_VARIANTS], StoreError> {
        let Some(outer) = self.outer[1].as_ref() else {
            return Err(StoreError::UnsupportedEventShape);
        };
        let outer = outer
            .as_deref()
            .map_err(|reason| StoreError::UnreadDeclaration(Box::new((**reason).clone())))?;
        keyed(outer)
    }
}

/// The outer event variants whose occurrences an index keys, by variant index. A variant that
/// wraps exactly one variant type begins each event with its pallet index and that pallet's event
/// variant index; an occurrence of any other variant has no index row.
pub(crate) fn keyed(outer: &Wire<Tree>) -> Result<[bool; OUTER_VARIANTS], StoreError> {
    let Some(pallets) = outer.pallets() else { return Err(StoreError::UnsupportedMetadata) };
    let mut keyed = [false; OUTER_VARIANTS];
    for pallet in pallets.choices() {
        let slot = keyed.get_mut(usize::from(pallet.index)).expect("a u8 index is below 256");
        *slot = outer.wrapped(pallet).is_some();
    }
    Ok(keyed)
}
