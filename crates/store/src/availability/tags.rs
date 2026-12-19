use parity_scale_codec::{Decode, Encode};

/// Which write a point read reports for a flat row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub enum Provenance {
    /// The write the publication applied.
    Applied,
    /// The version's recorded block, checked against the first held write by a typed read.
    Reported,
}
