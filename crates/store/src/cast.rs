//! Lengths and counts on hosts with 32-bit or 64-bit pointers.

pub(crate) const fn widen_u32_to_usize(value: u32) -> usize {
    #[expect(clippy::as_conversions, reason = "const fn: no const From, usize holds u32")]
    let result = value as usize;
    result
}

pub(crate) fn widen_usize_to_u64(value: usize) -> u64 {
    u64::try_from(value).expect("a usize fits in u64 on every target")
}

pub(crate) fn widen_usize_to_u128(value: usize) -> u128 {
    u128::try_from(value).expect("a usize fits in u128")
}
