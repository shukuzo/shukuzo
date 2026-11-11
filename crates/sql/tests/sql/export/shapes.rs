use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Choice {
    #[codec(index = 3)]
    Empty,
    #[codec(index = 129)]
    Optional(Option<Option<()>>),
    #[codec(index = 255)]
    Flag(bool),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Tree {
    End(u16),
    Next(Box<Self>),
}
