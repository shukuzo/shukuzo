use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) enum Ledger {
    #[codec(index = 2)]
    Store(u64),
    #[codec(index = 3)]
    Empty,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Call {
    #[codec(index = 7)]
    Ledger(Ledger),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum LedgerEvent {
    Stored(u64),
    Empty,
    Nested(Vec<Self>),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Event {
    #[codec(index = 7)]
    Ledger(LedgerEvent),
    #[codec(index = 11)]
    Other(LedgerEvent),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum OuterV1 {
    #[codec(index = 7)]
    Ledger(InnerV1),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum InnerV1 {
    #[codec(index = 0)]
    Batch(Vec<OuterV1>),
    #[codec(index = 1)]
    Store(u64),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum OuterV2 {
    #[codec(index = 7)]
    Ledger(InnerV2),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum InnerV2 {
    #[codec(index = 0)]
    Batch(Vec<OuterV2>),
    #[codec(index = 1)]
    Other(u64),
    #[codec(index = 5)]
    Store(u64),
}
