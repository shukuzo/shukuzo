//! What a metadata or version call of a runtime asks for.

use parity_scale_codec::{Decode, Encode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Selector {
    Metadata,
    Versions,
    Version(u32),
    Core,
}
