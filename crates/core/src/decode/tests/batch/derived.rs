use parity_scale_codec::{Compact, Encode};

#[derive(Encode, scale_info::TypeInfo)]
pub(crate) enum Shape {
    Unit,
    Fixed(u32, bool),
    Varying(Vec<u16>, Option<String>),
    Nested(Vec<Option<Vec<Option<u8>>>>),
    Empty((), [u8; 0], Vec<()>),
}

#[derive(Encode, scale_info::TypeInfo)]
pub(crate) enum Leaves {
    Applied(u32),
    Finished,
    Pair(u8, Compact<u64>),
    Started,
}

#[derive(Encode, scale_info::TypeInfo)]
pub(crate) enum Entry {
    Many(Vec<u16>),
    One(Leaves),
}
