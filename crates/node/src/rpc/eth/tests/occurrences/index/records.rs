use parity_scale_codec::Encode;
use scale_info::TypeInfo;
use sp_core::H256;

#[derive(Encode, TypeInfo)]
pub(crate) enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}

#[derive(Encode, TypeInfo)]
pub(crate) struct EventRecord {
    pub phase: Phase,
    pub event: RuntimeEvent,
    pub topics: Vec<H256>,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum RuntimeEvent {
    #[codec(index = 21)]
    Ethereum(Event),
    #[codec(index = 22)]
    Other(Event),
}

#[derive(Encode, TypeInfo)]
pub(crate) enum Event {
    Executed(H256),
}
