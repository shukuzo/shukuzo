#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum Reason {
    #[codec(index = 1)]
    A,
}
#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum Event {
    Changed { flag: bool, reason: Reason },
}
#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum RuntimeEvent {
    Pallet(Event),
}
