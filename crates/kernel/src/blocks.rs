//! Blocks, the windows that cover them and the files that hold them.

/// The first block a store keeps at finalized `head` when asked for `count` blocks, `head`
/// included, with nothing below `kept` left to keep; a `count` of zero asks for all.
pub fn floor(head: u32, count: u32, kept: u32) -> u32 {
    if count == 0 || count > head {
        return kept;
    }
    (head - (count - 1)).max(kept)
}

/// The first block not covered once the window `first..=last` joins a cover that reaches every
/// block below `next`; `None` where the window starts beyond `next`.
pub fn advance(next: u64, first: u32, last: u32) -> Option<u64> {
    if u64::from(first) > next { None } else { Some(next.max(u64::from(last) + 1)) }
}
