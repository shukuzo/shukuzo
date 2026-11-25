use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Choice {
    #[codec(index = 3)]
    Empty,
    #[codec(index = 129)]
    Some(Option<()>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Tree {
    End,
    Next(Box<Self>),
}
