#![expect(
    trivial_numeric_casts,
    reason = "the `parity_scale_codec::Encode` derive casts each variant index to usize"
)]

use parity_scale_codec::Encode;
use scale_info::TypeInfo;

// A call's recursive argument has no child field because the call is opaque.
// Its walk is compiled once and bounded by depth.
#[derive(Encode, TypeInfo)]
pub(crate) enum Tree {
    Leaf(u8),
    Branch(Vec<Self>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Ledger {
    Put(Tree),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    Ledger(Ledger),
    Remark(Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum RecursiveCall {
    Stop,
    Wrap(Box<Hidden>),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct Hidden {
    pub call: RecursiveCall,
    pub tree: Tree,
}

#[expect(dead_code, reason = "only the declaration is decoded")]
#[derive(Encode, TypeInfo)]
pub(crate) enum DeepCall {
    Deep(u8),
}

#[expect(dead_code, reason = "only the declaration is mapped")]
#[derive(Encode, TypeInfo)]
pub(crate) enum RemarkCall {
    Remark(Vec<u8>),
}

#[expect(dead_code, reason = "only the declaration is mapped")]
#[derive(Encode, TypeInfo)]
pub(crate) enum RemarkEvent {
    Remarked(u32),
}

#[expect(dead_code, reason = "only the declaration is decoded")]
#[derive(Encode, TypeInfo)]
pub(crate) enum ListCall {
    Flat(u8),
    Deep(Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Void {}

#[derive(Encode, TypeInfo)]
pub(crate) enum Inner {
    Fixed(u32),
    Bytes(Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct Wrapped(pub Inner);

#[derive(Encode, TypeInfo)]
pub(crate) enum Item {
    Inner(Wrapped),
    #[expect(dead_code, reason = "an arm of an uninhabited payload has no value")]
    Void(Void),
    Pair(u8, Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Class {
    Normal,
    Operational,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum IdenticalCall {
    Remark(u32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum IdenticalEvent {
    Remark(u32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Outer {
    #[codec(index = 7)]
    First,
    #[codec(index = 9)]
    Second,
}
