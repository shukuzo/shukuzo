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

#[derive(Encode, TypeInfo)]
pub(crate) enum Outer {
    Balances(Transfer),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Transfer {
    Empty,
    Paid(AccountId32),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Nested {
    #[codec(index = 1)]
    Contains(Outer),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum LargeLedger {
    #[codec(index = 2)]
    Store(Vec<u8>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum LargeCall {
    #[codec(index = 7)]
    Ledger(LargeLedger),
}
