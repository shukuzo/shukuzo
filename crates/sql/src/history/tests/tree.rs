use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Clone, Encode, TypeInfo)]
pub(crate) enum Tree {
    Leaf(u32),
    Next(Box<Self>),
}
