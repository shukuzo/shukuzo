//! Lowered walk tables encoded in the stock codec and linked into statement programs.

#![expect(
    clippy::as_conversions,
    clippy::cast_possible_truncation,
    clippy::disallowed_methods,
    trivial_numeric_casts,
    reason = "the parity_scale_codec::Encode and Decode derives expand with casts"
)]

use core::ops::Range;

use parity_scale_codec::{Decode, Encode};

use crate::decode::program;
use crate::schema::declaration::Bits;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    pub(crate) fn range(self) -> Option<Range<usize>> {
        let end = self.start.checked_add(self.len)?;
        Some(program::to_usize(self.start)..program::to_usize(end))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Width {
    U8,
    U16,
    U32,
    U64,
    U128,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Skip {
    Bytes { size: u64, exact: u32 },
    Walk(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Branch {
    Bytes { size: u64, exact: u32 },
    Walk(u32),
    Variant(u32),
    Report(u32),
}

#[derive(Debug, Clone, PartialEq, Eq, Decode, Encode)]
pub(crate) enum Walk {
    Leaf { size: u64, codec: bool },
    Repeat { size: u64, exact: u32, length: u32 },
    Bool,
    Char,
    Prefixed { text: bool },
    Compact(Width),
    Fields(Span),
    Sequence { item: Branch, length: u32, fixed: bool },
    Variant(Span),
    Bits(Bits),
    Nested { recursive: u32, inner: Skip },
    Report { ty: u32, inner: Skip, compact: Option<Width> },
}

const _: () = assert!(
    size_of::<Span>() == 8
        && size_of::<Skip>() <= 16
        && size_of::<Branch>() <= 16
        && size_of::<Walk>() <= 24,
    "flat lowered walk table entries stay compact",
);
