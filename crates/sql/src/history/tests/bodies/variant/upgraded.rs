use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Ledger {
    #[codec(index = 2)]
    Store(u64, bool),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    #[codec(index = 7)]
    Ledger(Ledger),
}
