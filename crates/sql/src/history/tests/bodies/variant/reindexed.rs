use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Ledger {
    #[codec(index = 5)]
    Store(u64),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    #[codec(index = 7)]
    Ledger(Ledger),
}
