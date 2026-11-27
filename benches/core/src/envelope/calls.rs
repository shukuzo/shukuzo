use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    #[codec(index = 7)]
    System(SystemCall),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum SystemCall {
    Remark { remark: Vec<u8> },
}
