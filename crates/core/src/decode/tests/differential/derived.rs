use super::Inner;
use parity_scale_codec::Encode;

#[derive(Encode, scale_info::TypeInfo)]
pub(crate) enum Call {
    #[codec(index = 3)]
    Other(u8),
    Announce {
        bytes: Option<Vec<u8>>,
        number: Option<u32>,
        inner: Option<Inner>,
    },
}
