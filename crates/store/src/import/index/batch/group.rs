#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the parity_scale_codec::Encode derive casts the variant indices and converts their tags"
)]

use parity_scale_codec::{Decode, Encode};

use crate::import::index::items::Members;

#[derive(Decode, Encode)]
pub(crate) enum Rows {
    Pending,
    Ready(Members),
}
