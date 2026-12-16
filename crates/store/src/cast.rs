//! Widens block counts in constant expressions.

pub(crate) const fn widen_u32_to_usize(value: u32) -> usize {
    #[expect(clippy::as_conversions, reason = "const fn: no const From, usize holds u32")]
    let result = value as usize;
    result
}
