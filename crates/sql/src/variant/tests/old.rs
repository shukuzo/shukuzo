#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum Reason {
    A,
}
#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum Event {
    Changed { flag: (), reason: Reason },
}
#[derive(parity_scale_codec::Encode, scale_info::TypeInfo)]
pub(crate) enum RuntimeEvent {
    Pallet(Event),
}
