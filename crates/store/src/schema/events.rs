use shukuzo_core::schema::declaration::Tree;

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
