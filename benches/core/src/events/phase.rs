use parity_scale_codec::{Decode, Encode};

#[derive(Debug, Clone, Copy, PartialEq, Decode, Encode)]
pub(crate) enum Phase {
    ApplyExtrinsic(u32),
    Finalization,
    Initialization,
}
