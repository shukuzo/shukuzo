use parity_scale_codec::Encode;
use scale_info::TypeInfo;

/// A runtime's call enum: one pallet's calls at that pallet's index.
#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    Keys(KeysCall),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum KeysCall {
    Read(u32),
}
