use parity_scale_codec::{Decode, Encode};

/// One kind of occurrence a lookup region can certify.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Decode, Encode)]
pub enum Occurrence {
    /// Values in event payloads.
    Events,
    /// Values in reversible storage key parts.
    Keys,
    /// Accounts that signed extrinsics.
    Signers,
    /// Hash prefixes of encoded extrinsics.
    Hashes,
    /// The pallet and variant of a call in an extrinsic.
    Calls,
    /// The pallet and variant of a direct event in a record.
    EventNames,
}
