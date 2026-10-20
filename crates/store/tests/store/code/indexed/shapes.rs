use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Node {
    Leaf(u32),
    #[codec(index = 7)]
    Branch(Vec<Self>),
}

/// A list item with a nested list of its own; unlike `Node` it is not recursive, so a list of
/// it is indexed by item.
#[derive(Encode, TypeInfo)]
pub(crate) enum Item {
    Leaf(u32),
    #[codec(index = 7)]
    Branch(Vec<u32>),
}
