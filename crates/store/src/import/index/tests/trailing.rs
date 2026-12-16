//! Event records with a trailing unit outside the event arm.

use parity_scale_codec::Encode;
use scale_info::TypeInfo;

#[derive(Encode, TypeInfo)]
pub(crate) struct TrailingUnit;

#[derive(Encode, TypeInfo)]
pub(crate) enum UnitPhase {
    ApplyExtrinsic(u32),
    Finalization,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum UnitEvent {
    With(TrailingUnit),
    Empty,
}

#[derive(Encode, TypeInfo)]
pub(crate) enum UnitOuter {
    Keys(UnitEvent),
}

#[derive(Encode, TypeInfo)]
pub(crate) struct TrailingRecord {
    pub phase: UnitPhase,
    pub event: UnitOuter,
    pub trailing: TrailingUnit,
}
