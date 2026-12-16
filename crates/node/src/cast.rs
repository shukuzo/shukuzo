//! Widens constant bounds and rounds counts to the nearest `f64`, ties to even.

pub(crate) const fn widen_u32_to_usize(value: u32) -> usize {
    #[expect(clippy::as_conversions, reason = "const fn: no const From, usize holds u32")]
    let result = value as usize;
    result
}

const _: () = assert!(usize::BITS <= u64::BITS, "a byte count fits in 64 bits");

pub(crate) const fn widen_usize_to_u64(value: usize) -> u64 {
    #[expect(clippy::as_conversions, reason = "const fn: no const From, width asserted above")]
    let result = value as u64;
    result
}

pub(crate) const fn round_u64_to_f64(value: u64) -> f64 {
    #[expect(
        clippy::as_conversions,
        clippy::cast_precision_loss,
        reason = "float narrowing: IEEE 754 rounds to nearest, ties to even"
    )]
    let result = value as f64;
    result
}

pub(crate) const fn round_u128_to_f64(value: u128) -> f64 {
    #[expect(
        clippy::as_conversions,
        clippy::cast_precision_loss,
        reason = "float narrowing: IEEE 754 rounds to nearest, ties to even"
    )]
    let result = value as f64;
    result
}
