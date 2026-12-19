use core::ops::RangeInclusive;

/// The blocks that `range` and `within` have in common, or `None` when they share none.
pub(crate) fn overlap(
    range: RangeInclusive<u32>,
    within: &RangeInclusive<u32>,
) -> Option<RangeInclusive<u32>> {
    let first = (*range.start()).max(*within.start());
    let last = (*range.end()).min(*within.end());
    if first <= last { Some(first..=last) } else { None }
}
