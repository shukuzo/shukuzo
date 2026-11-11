use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use sp_core::crypto::AccountId32;

#[derive(Encode, TypeInfo)]
pub(crate) enum Transfers {
    #[codec(index = 4)]
    Transfer { from: AccountId32, to: AccountId32, amount: u64 },
    #[codec(index = 5)]
    Endowed(Option<AccountId32>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum RuntimeEvent {
    #[codec(index = 9)]
    Balances(Transfers),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}
